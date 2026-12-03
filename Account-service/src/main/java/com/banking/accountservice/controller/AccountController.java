package com.banking.accountservice.controller;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.entity.Account;
import com.banking.accountservice.service.AccountService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.coyote.Response;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;

@RestController
@RequestMapping("/api/v1/accounts")
@Slf4j
@RequiredArgsConstructor
public class AccountController {

    private final AccountService accountService;

    @PostMapping
    public ResponseEntity<AccountResponse> createAccount (
            @Valid @RequestBody
            CreateAccountRequest createAccountRequest) {

        createAccountRequest.getAccountHolderName();
        createAccountRequest.getEmail();
        createAccountRequest.getPhone();
        createAccountRequest.getAccountType();
        createAccountRequest.getInitialDeposit();

        return ResponseEntity.status(HttpStatus.CREATED).body(accountService.createAccount(createAccountRequest));
    }

    @GetMapping("{accountNumber}")
    public ResponseEntity<AccountResponse> getAccount(
            @PathVariable String accountNumber
    )
    {
        return ResponseEntity.ok(accountService.getAccount(accountNumber));
    }

    @GetMapping("{accountNumber}/balance")
    public ResponseEntity<BigDecimal> getBalance(
            @PathVariable String accountNumber
    )
    {
        return ResponseEntity.ok(accountService.getBalance(accountNumber));
    }

    @PutMapping("{accountNumber}/block")
    public ResponseEntity<String> blockAccount(@PathVariable String accountNumber)
    {
        accountService.blockAccount(accountNumber);
        return ResponseEntity.ok("Account blocked");
    }

    /*
    * SAGA
    * step 1- Deduct balance
    * called by Transaction Service when transfer is initiated
    * */

    @PutMapping("{accountNumber}/deduct")
    public ResponseEntity<String> deductBalance(
            @PathVariable String accountNumber,
            @RequestParam BigDecimal amount
            )
    {
        accountService.deductbalance(accountNumber,amount);
        return ResponseEntity.ok("Balance deducted");
    }

    /*
    * SAGA
    * Step 4 - Compensating transaction endpoint
    * called by TRANSACTION SERVICE in TWO SCENARIOS
    * 1.Fraud detected-> refund sender (undo step 1)
    * 2.Transaction completed -> Credit receiver
    * */

    @PutMapping("{accountNumber}/credit")
    public ResponseEntity<String> creditBalance(
            @PathVariable String accountNumber,
            @RequestParam BigDecimal amount)
    {
        accountService.creditBalance(accountNumber,amount);
        return ResponseEntity.ok("BALANCE CERDITED SUCESSFULLY");
    }
}
