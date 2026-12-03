package com.banking.transactionservice.entity;

/*
* Transaction Lifecycle Flow
*
* PENDING-> PROCESSING-> COMPLETED (CLEAN TRANSACTION)
*
*                       ->PENDING_VERIFICATION (suspicious detected)
                    *                       ->COMPLETED (VERIFIED)
                    *                       -> FLAGGED (SAGA REFUND)
*                       ->FAILED
* */
public enum TransactionStatus {
    PENDING,
    PENDING_VERIFICATION,
    PROCESSING,
    COMPLETED,
    FAILED,
    FLAGGED
}
