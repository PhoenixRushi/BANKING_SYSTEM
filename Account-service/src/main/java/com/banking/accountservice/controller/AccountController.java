package com.banking.accountservice.controller;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.service.AccountService;
import com.banking.accountservice.security.AccountInternalApiKeyValidator;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;

@RestController
@RequestMapping("/api/v1/accounts")
@RequiredArgsConstructor
@Validated
public class AccountController {
    private final AccountService accountService;
    private final AccountInternalApiKeyValidator internalApiKeyValidator;

    @PostMapping
    public ResponseEntity<AccountResponse> createAccount(
            @Valid @RequestBody CreateAccountRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(accountService.createAccount(request));
    }

    @GetMapping("/{accountNumber}")
    public ResponseEntity<AccountResponse> getAccount(@PathVariable String accountNumber) {
        return ResponseEntity.ok(accountService.getAccount(accountNumber));
    }

    @GetMapping("/{accountNumber}/balance")
    public ResponseEntity<BigDecimal> getBalance(@PathVariable String accountNumber) {
        return ResponseEntity.ok(accountService.getBalance(accountNumber));
    }

    @PutMapping("/{accountNumber}/block")
    public ResponseEntity<Void> blockAccount(
            @PathVariable String accountNumber,
            @RequestHeader(value = "X-Internal-API-Key", required = false) String internalApiKey) {
        internalApiKeyValidator.validate(internalApiKey);
        accountService.blockAccount(accountNumber);
        return ResponseEntity.noContent().build();
    }

    @PutMapping("/{accountNumber}/deduct")
    public ResponseEntity<Void> deductBalance(
            @PathVariable String accountNumber,
            @RequestParam @Positive BigDecimal amount,
            @RequestParam @NotBlank String operationId,
            @RequestHeader(value = "X-Internal-API-Key", required = false) String internalApiKey) {
        internalApiKeyValidator.validate(internalApiKey);
        accountService.deductBalance(accountNumber, amount, operationId);
        return ResponseEntity.noContent().build();
    }

    @PutMapping("/{accountNumber}/credit")
    public ResponseEntity<Void> creditBalance(
            @PathVariable String accountNumber,
            @RequestParam @Positive BigDecimal amount,
            @RequestParam @NotBlank String operationId,
            @RequestHeader(value = "X-Internal-API-Key", required = false) String internalApiKey) {
        internalApiKeyValidator.validate(internalApiKey);
        accountService.creditBalance(accountNumber, amount, operationId);
        return ResponseEntity.noContent().build();
    }
}
