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

    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String,Object> kafkaTemplate;
    private final RedisTemplate<String,String>  redisTemplate;

    @Value("${fraud.max-transactions-per-minute}")
    private int maxTransactionsPerMinute;

    @Value("${fraud.suspicious-amount-multiplier}")
    private double suspiciousAmountmultiplier;

    @Value("${fraud.max-balance-percentage}")
    private double maxBalancePercentage;

    private static final String VERIFICATION_REQUIRED_TOPIC ="verification_required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC ="verification_clean_result";

    public void checkTransaction(Map<String, Object> payload) {
        String transactionId = (String) payload.get("transactionId");
        String accountNumber = (String) payload.get("senderAccountNumber");

        BigDecimal amount=new BigDecimal(payload.get("amount").toString());

        //Fetch real balance from Account service
        BigDecimal senderBalance=accountServiceClient.getBalance(accountNumber);
        log.info("checking Transaction : {} account: {} amount: {} balance: {}", transactionId, accountNumber, amount, senderBalance);

        FraudCheckResult result=performFraudChecks(accountNumber,amount,senderBalance);

        if(result.isFraud())
        {
            log.info("Suspicious activity detected -account: {}"+
                    "reason:{} - requesting OTP verification",
                    accountNumber,result.getReason());
            Map<String,Object> verificationEvent=new HashMap<>();
            verificationEvent.put("transactionId",transactionId);
            verificationEvent.put("accountNumber",accountNumber);
            verificationEvent.put("amount",amount);
            verificationEvent.put("senderBalance",senderBalance);
            verificationEvent.put("reason",result.getReason());

            kafkaTemplate.send(VERIFICATION_REQUIRED_TOPIC,transactionId,verificationEvent);
        }
        else {
            //transaction is clean
            log.info("Transaction is clean");

            Map<String,Object> transactionCleanEvent=new HashMap<>();
            transactionCleanEvent.put("transactionId",transactionId);
            transactionCleanEvent.put("isFraud",false);
            transactionCleanEvent.put("reason",result.getReason());

            kafkaTemplate.send(FRAUD_CHECK_CLEAN_RESULT_TOPIC,transactionId,transactionCleanEvent);

        }
    }

    private FraudCheckResult performFraudChecks(String accountNumber,
                                                BigDecimal amount,
                                                BigDecimal senderBalance) {

        //Pattern 1: Velocity Check
        if(isVelocityExceeded(accountNumber))
        {
            return new FraudCheckResult(
                    true,"too many transactions in 1min"+"" +
                    "-velocity limit exceeded");

        }

        //Pattern 2:Amount check
        if(isAmountSuspicious(accountNumber,amount))
        {
            return new FraudCheckResult(
                    true,"Unusal transaction amount"+
                    " - exceeded 3x your average"
            );
        }

        //Pattern 3:Balance Check
        if(senderBalance.compareTo(BigDecimal.ZERO)>0
            && isBalanceChackFailed(senderBalance,amount))
        {
            return new FraudCheckResult(true,
                    "Transaction exeed 90% of account balance");
        }

        return new FraudCheckResult(false,null);
    }

    private boolean isBalanceChackFailed(BigDecimal senderBalance, BigDecimal amount) {

        BigDecimal maxAllowed= senderBalance.multiply(
                BigDecimal.valueOf(maxBalancePercentage)
        );

        log.info("Balance check - amount: {} maxAllowed: {} suspicious: {}", amount, maxAllowed,amount.compareTo(maxAllowed)>0);

        return amount.compareTo(maxAllowed)>0;
    }

    private boolean isAmountSuspicious(String accountNumber, BigDecimal amount) {
        String avgKey = "fraud:avg_amount"+accountNumber;
        String avgstr=redisTemplate.opsForValue().get(avgKey);

        if(avgstr==null)
        {
            redisTemplate.opsForValue().set(avgKey,amount.toString());
            return false;
        }

        BigDecimal avgAmount=new BigDecimal(avgstr);
        BigDecimal threshold=avgAmount.multiply(
               BigDecimal.valueOf(suspiciousAmountmultiplier)
        );

        //Update running average
        BigDecimal newAvg=avgAmount.add(amount)
                .divide(BigDecimal.valueOf(2), 2, RoundingMode.HALF_UP);

        redisTemplate.opsForValue().set(avgKey,newAvg.toString());

        log.info("Amount check -amount: {} threshold: {} suspicious: {}",amount,threshold,amount.compareTo(threshold)>0 );

        return amount.compareTo(threshold)>0;
    }

    private boolean isVelocityExceeded(String accountNumber) {
        String key ="fraud:velocity"+ accountNumber;
        Long count=redisTemplate.opsForValue().increment(key);

        if(count!=null && count==1)
        {
            redisTemplate.expire(key, 60, TimeUnit.SECONDS);
        }
        log.info("Velocity check - account: {} count: {}/{}",
                accountNumber,count,maxTransactionsPerMinute);

        return count!=null&&count>maxTransactionsPerMinute;
    }

}
