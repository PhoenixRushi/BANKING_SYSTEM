package com.banking.paymentservice.service;

import com.banking.paymentservice.dto.CreatePaymentRequest;
import com.banking.paymentservice.dto.PaymentOrderResponse;
import com.banking.paymentservice.entity.Payment;
import com.banking.paymentservice.entity.PaymentStatus;
import com.banking.paymentservice.repository.PaymentRepository;
import com.razorpay.Order;
import com.razorpay.RazorpayClient;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentService {

    private static final String PAYMENT_COMPLETED_TOPIC = "payment.completed";
    private static final String PAYMENT_FAILED_TOPIC = "payment.failed";

    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${razorpay.key-id:}")
    private String keyId;

    @Value("${razorpay.key-secret:}")
    private String keySecret;

    @Value("${razorpay.webhook-secret:}")
    private String webhookSecret;

    public PaymentOrderResponse createPaymentOrder(CreatePaymentRequest request) throws Exception {
        if (keyId == null || keyId.isBlank() || keySecret == null || keySecret.isBlank()) {
            throw new IllegalStateException("Razorpay API credentials are not configured");
        }
        if (request.getAmount() == null || request.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("Payment amount must be greater than zero");
        }

        int amountInPaise = request.getAmount().movePointRight(2).intValueExact();
        RazorpayClient razorpay = new RazorpayClient(keyId, keySecret);

        JSONObject orderRequest = new JSONObject();
        orderRequest.put("amount", amountInPaise);
        orderRequest.put("currency", "INR");
        orderRequest.put("receipt", "rcpt_" + UUID.randomUUID().toString().replace("-", ""));

        Order razorpayOrder = razorpay.orders.create(orderRequest);

        Payment payment = new Payment();
        payment.setRazorpayOrderId(razorpayOrder.get("id").toString());
        payment.setAccountNumber(request.getAccountNumber());
        payment.setAmount(request.getAmount());
        payment.setCurrency("INR");
        payment.setStatus(PaymentStatus.CREATED);
        payment.setDescription(request.getDescription());

        Payment saved = paymentRepository.save(payment);
        return new PaymentOrderResponse(
                saved.getId(), saved.getRazorpayOrderId(), saved.getAmount(),
                saved.getCurrency(), keyId, saved.getStatus().name());
    }

    @Transactional
    public void handleWebhook(String rawPayload, String signature) {
        if (!isValidWebhookSignature(rawPayload, signature)) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED,
                    "Invalid Razorpay webhook signature");
        }

        JSONObject root = new JSONObject(rawPayload);
        String eventType = root.optString("event", "");
        if (!"payment.captured".equals(eventType) && !"payment.failed".equals(eventType)) {
            log.info("Ignoring unsupported Razorpay webhook event {}", eventType);
            return;
        }

        JSONObject paymentEntity = root.getJSONObject("payload")
                .getJSONObject("payment")
                .getJSONObject("entity");

        String orderId = paymentEntity.optString("order_id", "");
        String paymentId = paymentEntity.optString("id", "");
        if (orderId.isBlank()) {
            throw new IllegalArgumentException("Razorpay webhook is missing order_id");
        }

        Payment payment = paymentRepository.findByRazorpayOrderIdForUpdate(orderId)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Payment not found for Razorpay order " + orderId));

        // Webhooks may be delivered more than once. Terminal payment states
        // must not cause repeated account credits or state reversal.
        if (payment.getStatus() == PaymentStatus.COMPLETED
                || payment.getStatus() == PaymentStatus.FAILED) {
            log.info("Ignoring duplicate or late webhook for order {}", orderId);
            return;
        }

        if ("payment.captured".equals(eventType)) {
            payment.setRazorpayPaymentId(paymentId);
            payment.setStatus(PaymentStatus.COMPLETED);
            paymentRepository.save(payment);

            var event = new java.util.HashMap<String, Object>();
            event.put("paymentId", payment.getId());
            event.put("accountNumber", payment.getAccountNumber());
            event.put("amount", payment.getAmount());
            event.put("razorpayPaymentId", paymentId);
            sendAndWait(PAYMENT_COMPLETED_TOPIC, payment.getId(), event);
            log.info("Payment {} completed", payment.getId());
        } else if ("payment.failed".equals(eventType)) {
            payment.setRazorpayPaymentId(paymentId);
            payment.setStatus(PaymentStatus.FAILED);
            payment.setFailureReason("Payment failed via Razorpay");
            paymentRepository.save(payment);

            var event = new java.util.HashMap<String, Object>();
            event.put("paymentId", payment.getId());
            event.put("accountNumber", payment.getAccountNumber());
            event.put("amount", payment.getAmount());
            event.put("reason", payment.getFailureReason());
            sendAndWait(PAYMENT_FAILED_TOPIC, payment.getId(), event);
            log.warn("Payment {} failed", payment.getId());
        }
    }

    private boolean isValidWebhookSignature(String rawPayload, String signature) {
        if (webhookSecret == null || webhookSecret.isBlank()
                || rawPayload == null || signature == null || signature.isBlank()) {
            return false;
        }

        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(
                    webhookSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            String expected = HexFormat.of().formatHex(
                    mac.doFinal(rawPayload.getBytes(StandardCharsets.UTF_8)));
            return MessageDigest.isEqual(
                    expected.getBytes(StandardCharsets.US_ASCII),
                    signature.getBytes(StandardCharsets.US_ASCII));
        } catch (Exception exception) {
            throw new IllegalStateException("Unable to verify Razorpay webhook signature", exception);
        }
    }

    private void sendAndWait(String topic, String key, Object event) {
        try {
            kafkaTemplate.send(topic, key, event).get(10, TimeUnit.SECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException("Failed to publish payment event to " + topic, exception);
        }
    }
}
