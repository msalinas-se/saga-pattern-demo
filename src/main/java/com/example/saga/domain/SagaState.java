package com.example.saga.domain;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Persisted state of a single saga instance.
 *
 * The orchestrator writes to this table at every step transition.
 * If the service crashes mid-saga, the state here allows recovery
 * (resuming from the last completed step or triggering compensation).
 */
@Entity
@Table(name = "saga_state")
@Getter
@Setter
@NoArgsConstructor
public class SagaState {

    @Id
    private UUID id;

    @Column(nullable = false, unique = true)
    private String orderId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SagaStatus status;

    private String currentStep;

    // Order data — captured at saga start for use in compensations
    private String productId;
    private int quantity;
    private BigDecimal amount;
    private String currency;
    private String customerEmail;

    // Set after each successful step (needed for compensation)
    private String reservationId;
    private String transactionId;

    private String failureReason;

    @Column(nullable = false, updatable = false)
    private LocalDateTime createdAt;

    @Column(nullable = false)
    private LocalDateTime updatedAt;

    public static SagaState create(String orderId, String productId, int quantity,
                                   BigDecimal amount, String currency, String customerEmail) {
        SagaState state = new SagaState();
        state.id = UUID.randomUUID();
        state.orderId = orderId;
        state.status = SagaStatus.STARTED;
        state.productId = productId;
        state.quantity = quantity;
        state.amount = amount;
        state.currency = currency;
        state.customerEmail = customerEmail;
        state.createdAt = LocalDateTime.now();
        state.updatedAt = LocalDateTime.now();
        return state;
    }

    @PreUpdate
    public void onUpdate() {
        this.updatedAt = LocalDateTime.now();
    }
}
