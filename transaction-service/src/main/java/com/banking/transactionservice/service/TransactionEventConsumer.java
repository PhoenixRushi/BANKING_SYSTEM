package com.banking.transactionservice.service;

import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.TransactionStatus;
import com.banking.transactionservice.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.security.SecureRandom;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionEventConsumer {

    private static final long OTP_EXPIRY_MINUTES = 5;
    private static final String OTP_GENERATED_TOPIC = "transaction.otp.generated";
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    private final TransactionRepository transactionRepository;
    private final TransactionService transactionService;
    private final RedisTemplate<String, String> redisTemplate;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = "verification.required", groupId = "transaction-service-group")
    public void consumeVerificationRequired(@Payload Map<String, Object> payload) {
        String transactionId = requiredString(payload, "transactionId");
        String accountNumber = requiredString(payload, "accountNumber");
        String reason = requiredString(payload, "reason");

        Transaction transaction = transactionRepository.findById(transactionId)
                .orElseThrow(() -> new IllegalArgumentException("Transaction not found: " + transactionId));

        if (transaction.getStatus() != TransactionStatus.PROCESSING) {
            log.warn("Ignoring verification request for transaction {} in status {}",
                    transactionId, transaction.getStatus());
            return;
        }

        String otp = String.format("%06d", SECURE_RANDOM.nextInt(1_000_000));
        String otpKey = "verification:otp:" + transactionId;
        redisTemplate.opsForValue().set(otpKey, otp, OTP_EXPIRY_MINUTES, TimeUnit.MINUTES);

        transaction.setStatus(TransactionStatus.PENDING_VERIFICATION);
        transactionRepository.save(transaction);

        Map<String, Object> otpEvent = new HashMap<>();
        otpEvent.put("transactionId", transactionId);
        otpEvent.put("accountNumber", accountNumber);
        otpEvent.put("reason", reason);
        otpEvent.put("otp", otp);
        otpEvent.put("amount", transaction.getAmount());

        try {
            kafkaTemplate.send(OTP_GENERATED_TOPIC, transactionId, otpEvent)
                    .get(10, TimeUnit.SECONDS);
        } catch (Exception exception) {
            redisTemplate.delete(otpKey);
            transaction.setStatus(TransactionStatus.PROCESSING);
            transactionRepository.save(transaction);
            throw new IllegalStateException("Unable to publish OTP notification", exception);
        }

        log.info("OTP generated for transaction {}; expires in {} minutes",
                transactionId, OTP_EXPIRY_MINUTES);
    }

    @KafkaListener(topics = "fraud.check.clean", groupId = "transaction-service-group")
    public void consumeFraudCheckCleanResult(@Payload Map<String, Object> payload) {
        String transactionId = requiredString(payload, "transactionId");
        transactionService.processCleanResult(transactionId);
    }

    private String requiredString(Map<String, Object> payload, String key) {
        Object value = payload.get(key);
        if (value == null || value.toString().isBlank()) {
            throw new IllegalArgumentException("Missing required Kafka field: " + key);
        }
        return value.toString();
    }
}
