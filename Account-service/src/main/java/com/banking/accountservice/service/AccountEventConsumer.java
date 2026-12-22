package com.banking.accountservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountEventConsumer {
    private final AccountService accountService;

    @KafkaListener(topics = "transaction.completed", groupId = "account-service-group")
    public void consumeTransactionCompleted(@Payload Map<String, Object> payload) {
        String transactionId = requiredString(payload, "transactionId");
        String receiverAccountNumber = requiredString(payload, "receiverAccountNumber");
        BigDecimal amount = new BigDecimal(requiredString(payload, "amount"));

        accountService.creditBalance(receiverAccountNumber, amount,
                "TXN:" + transactionId + ":CREDIT");
        log.info("Receiver {} credited for transaction {}", receiverAccountNumber, transactionId);
    }

    @KafkaListener(topics = "fraud.detected", groupId = "account-service-group")
    public void consumeFraudDetected(@Payload Map<String, Object> payload) {
        String accountNumber = requiredString(payload, "accountNumber");
        accountService.blockAccount(accountNumber);
        log.warn("Fraud event processed; account {} blocked", accountNumber);
    }

    @KafkaListener(topics = "payment.completed", groupId = "account-service-payment-group")
    public void consumePaymentCompleted(@Payload Map<String, Object> payload) {
        String paymentId = requiredString(payload, "paymentId");
        String accountNumber = requiredString(payload, "accountNumber");
        BigDecimal amount = new BigDecimal(requiredString(payload, "amount"));

        accountService.creditBalance(accountNumber, amount,
                "PAYMENT:" + paymentId + ":CREDIT");
        log.info("Account {} credited for payment {}", accountNumber, paymentId);
    }

    private String requiredString(Map<String, Object> payload, String key) {
        Object value = payload.get(key);
        if (value == null || value.toString().isBlank()) {
            throw new IllegalArgumentException("Missing required Kafka field: " + key);
        }
        return value.toString();
    }
}
