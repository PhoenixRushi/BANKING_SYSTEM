package com.banking.accountservice.service;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.entity.Account;
import com.banking.accountservice.entity.AccountStatus;
import com.banking.accountservice.entity.AccountType;
import com.banking.accountservice.repository.AccountRepository;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.security.SecureRandom;
import java.time.LocalDateTime;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountService {

    private AccountRepository accountRepository;
    private static SecureRandom secureRandom= new SecureRandom();

    public AccountResponse createAccount(@Valid CreateAccountRequest createAccountRequest) {

        log.info("Creating account for : {}",createAccountRequest.getEmail());

        if(accountRepository.existsById(createAccountRequest.getEmail())){

            throw new RuntimeException("Account already exists for email :"+createAccountRequest.getEmail());
        }
        Account account = new Account();
        account.setAccountHolderName(createAccountRequest.getAccountHolderName());
        account.setEmail(createAccountRequest.getEmail());
        account.setPhone(createAccountRequest.getPhone());
        account.setAccountType(createAccountRequest.getAccountType());
        account.setStatus(AccountStatus.ACTIVE);
        account.setBalance(createAccountRequest.getInitialDeposit());
        account.setAccountNumber(generateAccountNumber());
        account.setDailytransactionLimit(
                createAccountRequest.getAccountType()== AccountType.SAVING
                ? new BigDecimal("1000000")
                : new BigDecimal("500000")
        );
//        account.setCreatedDate(LocalDateTime.now());

        Account savedAccount=accountRepository.save(account);
        log.info("Saved account for : {}",savedAccount.getAccountNumber());

        return mapToResponse(savedAccount);
    }

    /*
    * Get account by account number
    * @param accountNumber
    * @return
    * */
    public AccountResponse getAccount(String accountNumber) {
        Account account=accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(()->new RuntimeException("Account not found"));
        AccountResponse accountResponse=mapToResponse(account);

        return accountResponse;
    }


    /*
    * Get account balance
    * @param accountNumber
    * @return
    *  */
    public BigDecimal getBalance(String accountNumber) {
        Account account=accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(()->new RuntimeException("Account not found"));

        return account.getBalance();
    }

    /*
    * Block account -called by Fraud detection Service via Kafka
    * @param account Number
    * */
    public void blockAccount(String accountNumber) {

        log.info("Blocking account for : {}",accountNumber);
        Account account=accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(()->new RuntimeException("Account not found"));
        account.setStatus(AccountStatus.BLOCKED);
        accountRepository.save(account);
        log.info("Account blocked for : {}",accountNumber);
    }

    /*
    * Deduct balance from sender account
    * called by Transaction Service
    * @param accountNumber
    * @param amount*/
    public void deductbalance(String accountNumber, BigDecimal amount) {
        log.info("Deducting balance {} account for : {}",amount,accountNumber);

        Account account=accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(()->new RuntimeException("Account not found"));

        if(account.getStatus()!=AccountStatus.ACTIVE){
            throw new RuntimeException("Account status is not ACTIVE");
        }

        if(account.getBalance().subtract(amount).compareTo(amount)<=0){
            throw new RuntimeException("Insufficient funds for account balance");
        }

        account.setBalance(account.getBalance().subtract(amount));
        accountRepository.save(account);

        log.info("Balance {} account for : {} updated ",amount,accountNumber);
    }

    public void creditBalance(String accountNumber, BigDecimal amount) {

        log.info("Credit balance {} account for : {}",amount,accountNumber);

        Account account=accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(()->new RuntimeException("Account not found"));

        account.setBalance(account.getBalance().add(amount));
        accountRepository.save(account);

        log.info("Credit balance {} account for : {} updated ",amount,accountNumber);
    }



    //Generate unique 2 digit account number
    private String generateAccountNumber(){
        String accountNumber;

        do {

            long number = secureRandom.nextInt(1_000_000_000);

            accountNumber=String.format("%012d",number);
        }while(accountRepository.existsByAccountNumber(accountNumber));

        return accountNumber;
    }

    private AccountResponse mapToResponse(Account account){

        AccountResponse response = new AccountResponse();
        response.setAccountNumber(account.getAccountNumber());
        response.setAccountHolderName(account.getAccountHolderName());
        response.setEmail(account.getEmail());
        response.setPhone(account.getPhone());
        response.setAccountType(account.getAccountType());
        response.setBalance(account.getBalance());
        response.setDailytransactionLimit(account.getDailytransactionLimit());
        response.setCreatedDate(account.getCreatedDate());
        return response;
    }


}
