package com.example.saga.saga.orchestrator;

import com.example.saga.domain.SagaState;
import com.example.saga.domain.SagaStateRepository;
import com.example.saga.domain.SagaStatus;
import com.example.saga.event.KafkaTopics;
import com.example.saga.event.SagaEventType;
import com.example.saga.exception.SagaStepException;
import com.example.saga.outbox.entity.OutboxEvent;
import com.example.saga.outbox.repository.OutboxEventRepository;
import com.example.saga.step.SagaStep;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Saga Orchestrator — the brain of the saga.
 *
 * Responsibilities:
 *  1. Execute each step in order
 *  2. Persist saga state after every step (crash recovery)
 *  3. On step failure, trigger compensating transactions in reverse order
 *  4. Write all domain events to the Outbox (same transaction as state update)
 *
 * Why @Transactional on execute()?
 *   Each step execution + saga state update + outbox write must be atomic.
 *   If any part fails, the DB rolls back — no partial writes, no orphaned events.
 *
 * Execution order:
 *   Step 1: ReserveStock
 *   Step 2: ProcessPayment   ← most likely to fail
 *   Step 3: SendNotification
 *
 * Compensation order (reverse):
 *   Step 3: SendNotification.compensate() — send cancellation email
 *   Step 2: ProcessPayment.compensate()   — refund (if captured)
 *   Step 1: ReserveStock.compensate()     — cancel reservation
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SagaOrchestrator {

    private final SagaStateRepository sagaStateRepository;
    private final OutboxEventRepository outboxRepository;
    private final List<SagaStep> steps; // injected in order by Spring

    @Transactional
    public SagaState execute(String productId, int quantity, BigDecimal amount,
                              String currency, String customerEmail) {
        String orderId = UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        SagaState state = SagaState.create(orderId, productId, quantity, amount, currency, customerEmail);
        sagaStateRepository.save(state);

        // Write OrderCreated event to outbox
        outboxRepository.save(OutboxEvent.pending(
            orderId, SagaEventType.ORDER_CREATED, KafkaTopics.ORDER_EVENTS,
            String.format("{\"orderId\":\"%s\",\"productId\":\"%s\",\"amount\":%s}", orderId, productId, amount)
        ));

        log.info("=== Saga started — orderId={} ===", orderId);

        List<SagaStep> completed = new ArrayList<>();

        for (SagaStep step : steps) {
            try {
                state.setCurrentStep(step.name());
                sagaStateRepository.save(state);

                step.execute(state);
                completed.add(step);

                state.setStatus(stepToStatus(step.name()));
                sagaStateRepository.save(state);

                log.info("Step '{}' completed — orderId={}", step.name(), orderId);

            } catch (SagaStepException ex) {
                log.error("Step '{}' FAILED — orderId={}, reason={}", step.name(), orderId, ex.getMessage());
                state.setFailureReason(ex.getMessage());
                state.setStatus(SagaStatus.COMPENSATING);
                sagaStateRepository.save(state);

                compensate(state, completed);
                return state;
            }
        }

        state.setStatus(SagaStatus.COMPLETED);
        outboxRepository.save(OutboxEvent.pending(
            orderId, SagaEventType.ORDER_COMPLETED, KafkaTopics.ORDER_EVENTS,
            String.format("{\"orderId\":\"%s\",\"transactionId\":\"%s\"}", orderId, state.getTransactionId())
        ));
        sagaStateRepository.save(state);

        log.info("=== Saga COMPLETED — orderId={} ===", orderId);
        return state;
    }

    private void compensate(SagaState state, List<SagaStep> completedSteps) {
        log.warn("=== Starting compensation for orderId={} ===", state.getOrderId());

        // Compensate in reverse order
        for (int i = completedSteps.size() - 1; i >= 0; i--) {
            SagaStep step = completedSteps.get(i);
            try {
                step.compensate(state);
                log.info("Compensation for '{}' done — orderId={}", step.name(), state.getOrderId());
            } catch (Exception ex) {
                log.error("COMPENSATION FAILED for step '{}' — orderId={}, manual intervention required",
                    step.name(), state.getOrderId());
                state.setStatus(SagaStatus.FAILED);
                outboxRepository.save(OutboxEvent.pending(
                    state.getOrderId(),
                    SagaEventType.COMPENSATION_FAILED,
                    KafkaTopics.ORDER_EVENTS,
                    String.format("{\"orderId\":\"%s\",\"failedStep\":\"%s\"}", state.getOrderId(), step.name())
                ));
                sagaStateRepository.save(state);
                return;
            }
        }

        state.setStatus(SagaStatus.COMPENSATED);
        outboxRepository.save(OutboxEvent.pending(
            state.getOrderId(), SagaEventType.ORDER_FAILED, KafkaTopics.ORDER_EVENTS,
            String.format("{\"orderId\":\"%s\",\"reason\":\"%s\"}", state.getOrderId(), state.getFailureReason())
        ));
        sagaStateRepository.save(state);
        log.warn("=== Saga COMPENSATED — orderId={} ===", state.getOrderId());
    }

    private SagaStatus stepToStatus(String stepName) {
        return switch (stepName) {
            case "RESERVE_STOCK"      -> SagaStatus.STOCK_RESERVED;
            case "PROCESS_PAYMENT"    -> SagaStatus.PAYMENT_PROCESSED;
            case "SEND_NOTIFICATION"  -> SagaStatus.COMPLETED;
            default -> SagaStatus.STARTED;
        };
    }
}
