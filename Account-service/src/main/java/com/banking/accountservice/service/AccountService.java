package com.banking.accountservice.service;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.entity.Account;
import com.banking.accountservice.entity.AccountLedgerEntry;
import com.banking.accountservice.entity.AccountStatus;
import com.banking.accountservice.entity.AccountType;
import com.banking.accountservice.repository.AccountLedgerRepository;
import com.banking.accountservice.repository.AccountRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.security.SecureRandom;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountService {
    private final AccountRepository accountRepository;
    private final AccountLedgerRepository ledgerRepository;
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    @Transactional
    public AccountResponse createAccount(CreateAccountRequest request) {
        log.info("Creating account for: {}", request.getEmail());

        String normalizedEmail = request.getEmail().trim().toLowerCase();
        String normalizedPhone = request.getPhone().trim();

        if (accountRepository.existsByEmail(normalizedEmail)) {
            throw new IllegalArgumentException("An account already exists for this email");
        }
        if (accountRepository.existsByPhone(normalizedPhone)) {
            throw new IllegalArgumentException("An account already exists for this phone number");
        }

        Account account = new Account();
        account.setAccountHolderName(request.getAccountHolderName().trim());
        account.setAccountType(request.getAccountType());
        account.setPhone(normalizedPhone);
        account.setEmail(normalizedEmail);
        account.setAccountNumber(generateAccountNumber());
        account.setStatus(AccountStatus.ACTIVE);
        account.setBalance(request.getInitialDeposit());
        account.setDailytransactionLimit(
                request.getAccountType() == AccountType.SAVING
                        ? new BigDecimal("1000000.00")
                        : new BigDecimal("500000.00")
        );

        Account savedAccount = accountRepository.save(account);
        log.info("Account created: {}", savedAccount.getAccountNumber());
        return mapToResponse(savedAccount);
    }

    @Transactional(readOnly = true)
    public AccountResponse getAccount(String accountNumber) {
        return mapToResponse(accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new IllegalArgumentException("Account not found")));
    }

    @Transactional(readOnly = true)
    public BigDecimal getBalance(String accountNumber) {
        return accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new IllegalArgumentException("Account not found"))
                .getBalance();
    }

    @Transactional
    public void blockAccount(String accountNumber) {
        Account account = accountRepository.findByAccountNumberForUpdate(accountNumber)
                .orElseThrow(() -> new IllegalArgumentException("Account not found"));
        account.setStatus(AccountStatus.BLOCKED);
        log.info("Account blocked: {}", accountNumber);
    }

    /**
     * Stable operation IDs are supplied by the transaction service, e.g.
     * TXN:<transactionId>:DEBIT. Retrying the same operation won't debit twice.
     */
    @Transactional
    public void deductBalance(String accountNumber, BigDecimal amount, String operationId) {
        validateBalanceOperation(amount, operationId);
        Account account = accountRepository.findByAccountNumberForUpdate(accountNumber)
                .orElseThrow(() -> new IllegalArgumentException("Account not found"));

        if (ledgerRepository.existsByOperationId(operationId)) {
            return;
        }
        if (account.getStatus() != AccountStatus.ACTIVE) {
            throw new IllegalStateException("Account is not active");
        }
        if (account.getBalance().compareTo(amount) < 0) {
            throw new IllegalStateException("Insufficient account balance");
        }

        account.setBalance(account.getBalance().subtract(amount));
        saveLedgerEntry(operationId, accountNumber, "DEBIT", amount);
    }

    /**
     * Stable operation IDs prevent a duplicate Kafka event or retry from
     * crediting the same account more than once.
     */
    @Transactional
    public void creditBalance(String accountNumber, BigDecimal amount, String operationId) {
        validateBalanceOperation(amount, operationId);
        Account account = accountRepository.findByAccountNumberForUpdate(accountNumber)
                .orElseThrow(() -> new IllegalArgumentException("Account not found"));

        if (ledgerRepository.existsByOperationId(operationId)) {
            return;
        }

        account.setBalance(account.getBalance().add(amount));
        saveLedgerEntry(operationId, accountNumber, "CREDIT", amount);
    }

    private void saveLedgerEntry(String operationId, String accountNumber,
                                 String operationType, BigDecimal amount) {
        AccountLedgerEntry entry = new AccountLedgerEntry();
        entry.setOperationId(operationId);
        entry.setAccountNumber(accountNumber);
        entry.setOperationType(operationType);
        entry.setAmount(amount);
        ledgerRepository.save(entry);
    }

    private void validateBalanceOperation(BigDecimal amount, String operationId) {
        if (amount == null || amount.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("Amount must be greater than zero");
        }
        if (operationId == null || operationId.isBlank()) {
            throw new IllegalArgumentException("Operation ID is required for idempotency");
        }
    }

    private String generateAccountNumber() {
        String accountNumber;
        do {
            long number = SECURE_RANDOM.nextLong(1_000_000_000_000L);
            accountNumber = String.format("%012d", number);
        } while (accountRepository.existsByAccountNumber(accountNumber));
        return accountNumber;
    }

    private AccountResponse mapToResponse(Account account) {
        AccountResponse response = new AccountResponse();
        response.setId(account.getId());
        response.setAccountNumber(account.getAccountNumber());
        response.setAccountHolderName(account.getAccountHolderName());
        response.setEmail(account.getEmail());
        response.setPhone(account.getPhone());
        response.setAccountType(account.getAccountType());
        response.setStatus(account.getStatus());
        response.setBalance(account.getBalance());
        response.setDailytransactionLimit(account.getDailytransactionLimit());
        response.setCreatedDate(account.getCreatedDate());
        return response;
    }
}
