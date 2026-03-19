package com.example.saga.step.payment;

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
 * Step 2: Charge the customer via the payment gateway.
 *
 * execute()    — charges the card, writes PaymentProcessed to Outbox
 * compensate() — issues a refund (if payment was captured), writes PaymentFailed
 *
 * This is the most common failure point in e-commerce sagas.
 * When payment fails, the orchestrator compensates Step 1 (cancel reservation).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ProcessPaymentStep implements SagaStep {

    private final OutboxEventRepository outboxRepository;
    private final ObjectMapper objectMapper;
    private final Random random = new Random();

    // Configurable failure rate for demo purposes
    private volatile int failureRate = 30;

    @Override
    public String name() {
        return "PROCESS_PAYMENT";
    }

    @Override
    public void execute(SagaState state) {
        log.info("[STEP 2] Processing payment — orderId={}, amount={} {}",
            state.getOrderId(), state.getAmount(), state.getCurrency());

        if (random.nextInt(100) < failureRate) {
            throw new SagaStepException("Payment declined — insufficient funds or gateway timeout");
        }

        String transactionId = "TXN-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        state.setTransactionId(transactionId);

        outboxRepository.save(OutboxEvent.pending(
            state.getOrderId(),
            SagaEventType.PAYMENT_PROCESSED,
            KafkaTopics.PAYMENT_EVENTS,
            toJson(Map.of(
                "orderId", state.getOrderId(),
                "transactionId", transactionId,
                "amount", state.getAmount(),
                "currency", state.getCurrency()
            ))
        ));

        log.info("[STEP 2] Payment processed — transactionId={}", transactionId);
    }

    @Override
    public void compensate(SagaState state) {
        // Only refund if payment was actually captured
        if (state.getTransactionId() == null) {
            log.info("[COMPENSATE STEP 2] No transaction to refund — payment was never processed");
            return;
        }

        log.warn("[COMPENSATE STEP 2] Issuing refund — transactionId={}", state.getTransactionId());

        outboxRepository.save(OutboxEvent.pending(
            state.getOrderId(),
            SagaEventType.PAYMENT_FAILED,
            KafkaTopics.PAYMENT_EVENTS,
            toJson(Map.of(
                "orderId", state.getOrderId(),
                "transactionId", state.getTransactionId(),
                "refundStatus", "REFUND_QUEUED",
                "reason", state.getFailureReason()
            ))
        ));
    }

    public void setFailureRate(int rate) {
        this.failureRate = Math.max(0, Math.min(100, rate));
        log.info("Payment step failure rate set to {}%", this.failureRate);
    }

    private String toJson(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize outbox payload", e);
        }
    }
}
