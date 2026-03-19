package com.example.saga.step.inventory;

import com.example.saga.domain.SagaState;
import com.example.saga.event.KafkaTopics;
import com.example.saga.event.SagaEventType;
import com.example.saga.exception.SagaStepException;
import com.example.saga.outbox.entity.OutboxEvent;
import com.example.saga.outbox.repository.OutboxEventRepository;
import com.example.saga.step.SagaStep;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Random;
import java.util.UUID;

/**
 * Step 1: Reserve stock in the inventory system.
 *
 * execute()    — generates a reservationId, writes StockReserved event to Outbox
 * compensate() — cancels the reservation, writes StockReservationCancelled to Outbox
 *
 * The Outbox write happens in the same transaction as the saga state update
 * (orchestrated by SagaOrchestrator via @Transactional).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ReserveStockStep implements SagaStep {

    private final OutboxEventRepository outboxRepository;
    private final ObjectMapper objectMapper;
    private final Random random = new Random();

    @Override
    public String name() {
        return "RESERVE_STOCK";
    }

    @Override
    public void execute(SagaState state) {
        log.info("[STEP 1] Reserving stock — orderId={}, productId={}, qty={}",
            state.getOrderId(), state.getProductId(), state.getQuantity());

        // Simulate occasional inventory failures
        if (random.nextInt(100) < 10) {
            throw new SagaStepException("Inventory service unavailable — could not reserve stock");
        }

        String reservationId = "RES-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        state.setReservationId(reservationId);

        // Write event to Outbox (same transaction as saga state update)
        outboxRepository.save(OutboxEvent.pending(
            state.getOrderId(),
            SagaEventType.STOCK_RESERVED,
            KafkaTopics.INVENTORY_EVENTS,
            toJson(Map.of(
                "orderId", state.getOrderId(),
                "productId", state.getProductId(),
                "quantity", state.getQuantity(),
                "reservationId", reservationId
            ))
        ));

        log.info("[STEP 1] Stock reserved — reservationId={}", reservationId);
    }

    @Override
    public void compensate(SagaState state) {
        if (state.getReservationId() == null) return;

        log.warn("[COMPENSATE STEP 1] Cancelling stock reservation — reservationId={}", state.getReservationId());

        outboxRepository.save(OutboxEvent.pending(
            state.getOrderId(),
            SagaEventType.STOCK_RESERVATION_CANCELLED,
            KafkaTopics.INVENTORY_EVENTS,
            toJson(Map.of(
                "orderId", state.getOrderId(),
                "reservationId", state.getReservationId(),
                "reason", state.getFailureReason() != null ? state.getFailureReason() : "Saga compensation"
            ))
        ));

        log.info("[COMPENSATE STEP 1] Cancellation event queued for reservationId={}", state.getReservationId());
    }

    private String toJson(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize outbox payload", e);
        }
    }
}
