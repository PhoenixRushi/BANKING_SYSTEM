package com.banking.transactionservice.service;

import com.banking.transactionservice.client.AccountServiceClient;
import com.banking.transactionservice.dto.TransactionResponse;
import com.banking.transactionservice.dto.TransferRequest;
import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.TransactionStatus;
import com.banking.transactionservice.entity.TransactionType;
import com.banking.transactionservice.event.TransactionCompletedEvent;
import com.banking.transactionservice.event.TransactionInitiatedEvent;
import com.banking.transactionservice.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionService {

    private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";
    private static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";
    private static final String TRANSACTION_REFUNDED_TOPIC = "transaction.refunded";
    private static final String FRAUD_DETECTED_TOPIC = "fraud.detected";

    private final TransactionRepository transactionRepository;
    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final StringRedisTemplate redisTemplate;

    public TransactionResponse transfer(TransferRequest request) {
        validateTransfer(request);

        BigDecimal senderBalanceBefore =
                accountServiceClient.getBalance(request.getSenderAccountNumber());

        // Verify the destination exists before debiting the sender.
        accountServiceClient.getBalance(request.getReceiverAccountNumber());

        Transaction transaction = new Transaction();
        transaction.setSenderAccountNumber(request.getSenderAccountNumber());
        transaction.setReceiverAccountNumber(request.getReceiverAccountNumber());
        transaction.setAmount(request.getAmount());
        transaction.setType(TransactionType.TRANSFER);
        transaction.setStatus(TransactionStatus.PROCESSING);
        transaction.setDescription(request.getDescription());
        transaction.setReferenceNumber(UUID.randomUUID().toString());

        Transaction saved = transactionRepository.save(transaction);
        String transactionId = saved.getId();
        boolean debitConfirmed = false;

        try {
            accountServiceClient.deductBalance(
                    saved.getSenderAccountNumber(),
                    saved.getAmount(),
                    "TXN:" + transactionId + ":DEBIT");
            debitConfirmed = true;

            TransactionInitiatedEvent event = new TransactionInitiatedEvent(
                    transactionId,
                    saved.getSenderAccountNumber(),
                    saved.getReceiverAccountNumber(),
                    saved.getAmount(),
                    saved.getDescription(),
                    senderBalanceBefore
            );
            sendAndWait(TRANSACTION_INITIATED_TOPIC, transactionId, event);
            log.info("Transaction {} debited and sent for fraud screening", transactionId);
        } catch (Exception exception) {
            if (debitConfirmed) {
                try {
                    accountServiceClient.creditBalance(
                            saved.getSenderAccountNumber(),
                            saved.getAmount(),
                            "TXN:" + transactionId + ":REFUND");
                } catch (Exception compensationException) {
                    exception.addSuppressed(compensationException);
                    log.error("Automatic compensation failed for transaction {}", transactionId,
                            compensationException);
                }
            }

            saved.setStatus(TransactionStatus.FAILED);
            saved.setFailureReason("Transfer initiation failed: " + exception.getMessage());
            transactionRepository.save(saved);
            throw new IllegalStateException("Unable to initiate transaction " + transactionId, exception);
        }

        return mapToResponse(saved);
    }

    @Transactional
    public TransactionResponse verifyOTP(String transactionId, String otp) {
        Transaction transaction = transactionRepository.findByIdForUpdate(transactionId)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Transaction not found: " + transactionId));

        if (transaction.getStatus() != TransactionStatus.PENDING_VERIFICATION) {
            throw new IllegalStateException(
                    "OTP verification is not available for transaction status " + transaction.getStatus());
        }

        String otpKey = "verification:otp:" + transactionId;
        String storedOtp = redisTemplate.opsForValue().get(otpKey);

        if (storedOtp == null) {
            compensateTransaction(transaction, "OTP expired; transaction cancelled");
            return mapToResponse(transaction);
        }

        if (!storedOtp.equals(otp)) {
            redisTemplate.delete(otpKey);
            blockAccountAndCompensate(transaction, "Incorrect OTP; account blocked for security");
            return mapToResponse(transaction);
        }

        redisTemplate.delete(otpKey);
        completeTransaction(transaction);
        return mapToResponse(transaction);
    }

    private void completeTransaction(Transaction transaction) {
        if (transaction.getStatus() == TransactionStatus.COMPLETED) {
            return;
        }
        if (transaction.getStatus() != TransactionStatus.PROCESSING
                && transaction.getStatus() != TransactionStatus.PENDING_VERIFICATION) {
            throw new IllegalStateException("Cannot complete transaction in status "
                    + transaction.getStatus());
        }

        TransactionCompletedEvent event = new TransactionCompletedEvent(
                transaction.getId(),
                transaction.getSenderAccountNumber(),
                transaction.getReceiverAccountNumber(),
                transaction.getAmount(),
                transaction.getDescription()
        );

        // Wait for Kafka acknowledgement before making this transaction terminal.
        sendAndWait(TRANSACTION_COMPLETED_TOPIC, transaction.getId(), event);

        transaction.setStatus(TransactionStatus.COMPLETED);
        transaction.setCompletedAt(LocalDateTime.now());
        transactionRepository.save(transaction);
        log.info("Transaction {} completed", transaction.getId());
    }

    private void blockAccountAndCompensate(Transaction transaction, String reason) {
        Map<String, Object> fraudEvent = new HashMap<>();
        fraudEvent.put("transactionId", transaction.getId());
        fraudEvent.put("accountNumber", transaction.getSenderAccountNumber());
        fraudEvent.put("reason", reason);

        sendAndWait(FRAUD_DETECTED_TOPIC, transaction.getSenderAccountNumber(), fraudEvent);
        compensateTransaction(transaction, reason);
    }

    private void compensateTransaction(Transaction transaction, String reason) {
        if (transaction.getStatus() == TransactionStatus.FLAGGED
                || transaction.getStatus() == TransactionStatus.FAILED
                || transaction.getStatus() == TransactionStatus.COMPLETED) {
            return;
        }

        if (transaction.getStatus() != TransactionStatus.PROCESSING
                && transaction.getStatus() != TransactionStatus.PENDING_VERIFICATION) {
            throw new IllegalStateException("Cannot refund transaction in status "
                    + transaction.getStatus());
        }

        accountServiceClient.creditBalance(
                transaction.getSenderAccountNumber(),
                transaction.getAmount(),
                "TXN:" + transaction.getId() + ":REFUND");

        transaction.setStatus(TransactionStatus.FLAGGED);
        transaction.setFailureReason(reason + " at " + LocalDateTime.now());
        transactionRepository.save(transaction);

        Map<String, Object> refundEvent = new HashMap<>();
        refundEvent.put("transactionId", transaction.getId());
        refundEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
        refundEvent.put("amount", transaction.getAmount());
        refundEvent.put("reason", reason);
        sendAndWait(TRANSACTION_REFUNDED_TOPIC, transaction.getId(), refundEvent);

        log.info("Transaction {} refunded", transaction.getId());
    }

    @Transactional
    public void processCleanResult(String transactionId) {
        Transaction transaction = transactionRepository.findByIdForUpdate(transactionId)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Transaction not found: " + transactionId));

        if (transaction.getStatus() != TransactionStatus.PROCESSING) {
            log.warn("Ignoring clean result for transaction {} in status {}",
                    transactionId, transaction.getStatus());
            return;
        }
        completeTransaction(transaction);
    }

    @Transactional(readOnly = true)
    public List<TransactionResponse> getTransactionHistory(String accountNumber) {
        return transactionRepository.findBySenderAccountNumberOrderByCreatedAtDesc(accountNumber)
                .stream()
                .map(this::mapToResponse)
                .collect(Collectors.toList());
    }

    @Transactional(readOnly = true)
    public TransactionResponse getTransaction(String transactionId) {
        return mapToResponse(transactionRepository.findById(transactionId)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Transaction not found: " + transactionId)));
    }

    private void validateTransfer(TransferRequest request) {
        if (request == null || request.getSenderAccountNumber() == null
                || request.getSenderAccountNumber().isBlank()
                || request.getReceiverAccountNumber() == null
                || request.getReceiverAccountNumber().isBlank()) {
            throw new IllegalArgumentException("Sender and receiver account numbers are required");
        }
        if (request.getAmount() == null || request.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("Transfer amount must be greater than zero");
        }
        if (request.getSenderAccountNumber().equals(request.getReceiverAccountNumber())) {
            throw new IllegalArgumentException("Sender and receiver accounts must be different");
        }
    }

    private void sendAndWait(String topic, String key, Object event) {
        try {
            kafkaTemplate.send(topic, key, event).get(10, TimeUnit.SECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException("Failed to publish event to topic " + topic, exception);
        }
    }

    private TransactionResponse mapToResponse(Transaction transaction) {
        TransactionResponse response = new TransactionResponse();
        response.setId(transaction.getId());
        response.setSenderAccountNumber(transaction.getSenderAccountNumber());
        response.setReceiverAccountNumber(transaction.getReceiverAccountNumber());
        response.setAmount(transaction.getAmount());
        response.setType(transaction.getType());
        response.setStatus(transaction.getStatus());
        response.setDescription(transaction.getDescription());
        response.setFailureReason(transaction.getFailureReason());
        response.setReferenceNumber(transaction.getReferenceNumber());
        response.setCreatedAt(transaction.getCreatedAt());
        response.setCompletedAt(transaction.getCompletedAt());
        return response;
    }
}
