package com.example.saga.domain;

public enum SagaStatus {
    STARTED,
    STOCK_RESERVED,
    PAYMENT_PROCESSED,
    COMPLETED,
    COMPENSATING,   // rolling back — compensation in progress
    COMPENSATED,    // all compensations applied successfully
    FAILED          // compensation also failed — needs manual intervention
}
