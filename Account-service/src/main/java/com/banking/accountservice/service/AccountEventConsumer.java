package com.banking.accountservice.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;

@Service
@Slf4j
public class AccountEventConsumer {

    /*
    * Consume transaction.complete event from Kafka
    * Credits receiver account
    * @param payload
    * */
    @KafkaListener(topics = "transaction.completed")
    public void consumeTranscationComplete(
            @Payload Map<String,Object> payload
            )
    {
        try {
            String receiverAccountNumber = (String) payload.get("receiverAccountNumber");
            BigDecimal amount = new BigDecimal(payload.get("amount").toString());

            log.info("Crediting Account : {} amount : {}", receiverAccountNumber, amount);
        } catch (Exception e) {
            log.error("Error in consume transcation complete(crediting) : {}", e.getMessage());
        }
    }

    /*
    * Consume fraud.detected event from kafka
    * Blocks the flagged account
    * @param payload
    * */

    @KafkaListener(topics ="fraud.detected" )
    public void consumerFraudDetected
            (@Payload Map<String,Object> payload)
    {
        try {
            String accountNumber= (String) payload.get("accountNumber");
            log.info("Fraud detected  - blocking account : {}", accountNumber);
        }
        catch (Exception e) {
            log.error("Error blocking account : {}", e.getMessage());
        }
    }


}
