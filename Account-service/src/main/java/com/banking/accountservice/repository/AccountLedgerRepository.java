package com.banking.accountservice.repository;

import com.banking.accountservice.entity.AccountLedgerEntry;
import org.springframework.data.jpa.repository.JpaRepository;

public interface AccountLedgerRepository extends JpaRepository<AccountLedgerEntry, String> {
    boolean existsByOperationId(String operationId);
}
