package com.banking.notificationservice.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
public class NotificationService {

    // Delivery is simulated with logs in this learning project. Configure a
    // real SMS/email provider before describing these messages as delivered.

    @KafkaListener(topics = "transaction.completed", groupId = "notification-service-group")
    public void consumeTransactionCompleted(@Payload Map<String, Object> payload) {
        String sender = value(payload, "senderAccountNumber");
        String receiver = value(payload, "receiverAccountNumber");
        String amount = value(payload, "amount");

        sendAlert(sender, "DEBIT ALERT",
                String.format("₹%s debited from account %s", amount, sender));
        sendAlert(receiver, "CREDIT ALERT",
                String.format("₹%s credited to account %s", amount, receiver));
    }

    @KafkaListener(topics = "fraud.detected", groupId = "notification-service-group")
    public void consumeFraudDetected(@Payload Map<String, Object> payload) {
        String accountNumber = value(payload, "accountNumber");
        String reason = value(payload, "reason");
        sendAlert(accountNumber, "ACCOUNT BLOCKED",
                String.format("Account %s was blocked. Reason: %s", accountNumber, reason));
    }

    @KafkaListener(topics = "transaction.otp.generated", groupId = "notification-service-group")
    public void consumeOtpGenerated(@Payload Map<String, Object> payload) {
        String accountNumber = value(payload, "accountNumber");
        String otp = value(payload, "otp");
        String amount = value(payload, "amount");
        String reason = value(payload, "reason");

        // This OTP appears in logs only for local demonstration; never log OTPs
        // in a production environment.
        sendAlert(accountNumber, "TRANSACTION VERIFICATION REQUIRED",
                String.format("Suspicious transaction of ₹%s. Reason: %s. OTP: %s (valid for 5 minutes).",
                        amount, reason, otp));
    }

    @KafkaListener(topics = "transaction.refunded", groupId = "notification-service-group")
    public void consumeTransactionRefunded(@Payload Map<String, Object> payload) {
        String sender = value(payload, "senderAccountNumber");
        String amount = value(payload, "amount");
        String reason = value(payload, "reason");
        sendAlert(sender, "REFUND PROCESSED",
                String.format("₹%s was refunded to account %s. Reason: %s.", amount, sender, reason));
    }

    @KafkaListener(topics = "payment.completed", groupId = "notification-service-group")
    public void consumePaymentCompleted(@Payload Map<String, Object> payload) {
        sendAlert(value(payload, "accountNumber"), "PAYMENT SUCCESSFUL",
                String.format("Payment of ₹%s completed. Razorpay ID: %s",
                        value(payload, "amount"), value(payload, "razorpayPaymentId")));
    }

    @KafkaListener(topics = "payment.failed", groupId = "notification-service-group")
    public void consumePaymentFailed(@Payload Map<String, Object> payload) {
        sendAlert(value(payload, "accountNumber"), "PAYMENT FAILED",
                String.format("Payment of ₹%s could not be processed. Reason: %s",
                        value(payload, "amount"), value(payload, "reason")));
    }

    private String value(Map<String, Object> payload, String key) {
        Object value = payload.get(key);
        if (value == null) {
            throw new IllegalArgumentException("Missing notification event field: " + key);
        }
        return value.toString();
    }

    private void sendAlert(String accountNumber, String subject, String message) {
        log.info("SIMULATED NOTIFICATION | Account: {} | Subject: {} | Message: {}",
                accountNumber, subject, message);
    }
}
