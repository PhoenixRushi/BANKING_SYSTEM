package com.banking.accountservice.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.hibernate.annotations.CreationTimestamp;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * Stores each balance-changing operation once. A unique operationId makes
 * Kafka redelivery and transaction-service retries idempotent.
 */
@Entity
@Table(name = "account_ledger_entries")
@Data
@AllArgsConstructor
@NoArgsConstructor
public class AccountLedgerEntry {
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;

    @Column(nullable = false, unique = true, length = 150)
    private String operationId;

    @Column(nullable = false)
    private String accountNumber;

    @Column(nullable = false, length = 16)
    private String operationType;

    @Column(nullable = false, precision = 15, scale = 2)
    private BigDecimal amount;

    @CreationTimestamp
    private LocalDateTime createdAt;
}
