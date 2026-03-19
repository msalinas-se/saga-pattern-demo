package com.example.saga.api.dto;

import com.example.saga.domain.SagaState;
import com.example.saga.domain.SagaStatus;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record SagaResponse(
    String orderId,
    SagaStatus status,
    String currentStep,
    String transactionId,
    String reservationId,
    String failureReason,
    BigDecimal amount,
    String currency,
    LocalDateTime createdAt
) {
    public static SagaResponse from(SagaState state) {
        return new SagaResponse(
            state.getOrderId(),
            state.getStatus(),
            state.getCurrentStep(),
            state.getTransactionId(),
            state.getReservationId(),
            state.getFailureReason(),
            state.getAmount(),
            state.getCurrency(),
            state.getCreatedAt()
        );
    }
}
