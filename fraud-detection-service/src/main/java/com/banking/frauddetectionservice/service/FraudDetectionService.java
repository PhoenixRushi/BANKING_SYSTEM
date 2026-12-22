package com.banking.frauddetectionservice.service;

import com.banking.frauddetectionservice.client.AccountServiceClient;
import com.banking.frauddetectionservice.model.FraudCheckResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionService {

    private static final String VERIFICATION_REQUIRED_TOPIC = "verification.required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC = "fraud.check.clean";

    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;

    @Value("${fraud.max-transactions-per-minute:5}")
    private int maxTransactionsPerMinute;

    @Value("${fraud.suspicious-amount-multiplier:3.0}")
    private double suspiciousAmountMultiplier;

    @Value("${fraud.max-balance-percentage:0.90}")
    private double maxBalancePercentage;

    public void checkTransaction(Map<String, Object> payload) {
        String transactionId = requiredString(payload, "transactionId");
        String accountNumber = requiredString(payload, "senderAccountNumber");
        BigDecimal amount = new BigDecimal(requiredString(payload, "amount"));

        Object balanceBeforeValue = payload.get("senderBalanceBefore");
        BigDecimal senderBalanceBefore = balanceBeforeValue == null
                ? accountServiceClient.getBalance(accountNumber)
                : new BigDecimal(balanceBeforeValue.toString());

        FraudCheckResult result = performFraudChecks(accountNumber, amount, senderBalanceBefore);
        Map<String, Object> resultEvent = new HashMap<>();
        resultEvent.put("transactionId", transactionId);
        resultEvent.put("isFraud", result.isFraud());
        resultEvent.put("reason", result.getReason());

        if (result.isFraud()) {
            resultEvent.put("accountNumber", accountNumber);
            resultEvent.put("amount", amount);
            sendAndWait(VERIFICATION_REQUIRED_TOPIC, transactionId, resultEvent);
            log.warn("Transaction {} requires verification: {}", transactionId, result.getReason());
        } else {
            sendAndWait(FRAUD_CHECK_CLEAN_RESULT_TOPIC, transactionId, resultEvent);
            log.info("Transaction {} passed fraud checks", transactionId);
        }
    }

    private FraudCheckResult performFraudChecks(String accountNumber,
                                                BigDecimal amount,
                                                BigDecimal senderBalance) {
        if (isVelocityExceeded(accountNumber)) {
            return new FraudCheckResult(true, "Transaction velocity limit exceeded");
        }
        if (isAmountSuspicious(accountNumber, amount)) {
            return new FraudCheckResult(true, "Transaction amount is unusual for this account");
        }
        if (senderBalance.compareTo(BigDecimal.ZERO) > 0
                && isBalanceCheckFailed(senderBalance, amount)) {
            return new FraudCheckResult(true, "Transaction exceeds the configured balance percentage");
        }
        return new FraudCheckResult(false, null);
    }

    private boolean isBalanceCheckFailed(BigDecimal balance, BigDecimal amount) {
        BigDecimal maxAllowed = balance.multiply(BigDecimal.valueOf(maxBalancePercentage));
        return amount.compareTo(maxAllowed) > 0;
    }

    private boolean isAmountSuspicious(String accountNumber, BigDecimal amount) {
        String key = "fraud:avg_amount:" + accountNumber;
        String storedAverage = redisTemplate.opsForValue().get(key);

        if (storedAverage == null) {
            redisTemplate.opsForValue().set(key, amount.toPlainString());
            return false;
        }

        BigDecimal average = new BigDecimal(storedAverage);
        BigDecimal threshold = average.multiply(BigDecimal.valueOf(suspiciousAmountMultiplier));
        boolean suspicious = amount.compareTo(threshold) > 0;

        // Update the moving average only for transactions that pass this rule.
        if (!suspicious) {
            BigDecimal updatedAverage = average.multiply(new BigDecimal("0.8"))
                    .add(amount.multiply(new BigDecimal("0.2")))
                    .setScale(2, RoundingMode.HALF_UP);
            redisTemplate.opsForValue().set(key, updatedAverage.toPlainString());
        }
        return suspicious;
    }

    private boolean isVelocityExceeded(String accountNumber) {
        String key = "fraud:velocity:" + accountNumber;
        Long count = redisTemplate.opsForValue().increment(key);

        if (count != null && count == 1L) {
            redisTemplate.expire(key, 60, TimeUnit.SECONDS);
        }
        return count != null && count > maxTransactionsPerMinute;
    }

    private void sendAndWait(String topic, String key, Object event) {
        try {
            kafkaTemplate.send(topic, key, event).get(10, TimeUnit.SECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException("Failed to publish fraud result to " + topic, exception);
        }
    }

    private String requiredString(Map<String, Object> payload, String key) {
        Object value = payload.get(key);
        if (value == null || value.toString().isBlank()) {
            throw new IllegalArgumentException("Missing required transaction field: " + key);
        }
        return value.toString();
    }
}
