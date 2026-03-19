package com.example.saga.step.notification;

import com.example.saga.domain.SagaState;
import com.example.saga.event.KafkaTopics;
import com.example.saga.event.SagaEventType;
import com.example.saga.outbox.entity.OutboxEvent;
import com.example.saga.outbox.repository.OutboxEventRepository;
import com.example.saga.step.SagaStep;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * Step 3: Send order confirmation to the customer.
 *
 * Notifications are best-effort — compensation is a no-op.
 * If we already sent a confirmation and later roll back, we send
 * a separate cancellation notification, not "undo" the first email.
 *
 * This demonstrates that not all saga steps need symmetric compensation.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SendNotificationStep implements SagaStep {

    private final OutboxEventRepository outboxRepository;
    private final ObjectMapper objectMapper;

    @Override
    public String name() {
        return "SEND_NOTIFICATION";
    }

    @Override
    public void execute(SagaState state) {
        log.info("[STEP 3] Sending order confirmation — orderId={}, email={}",
            state.getOrderId(), state.getCustomerEmail());

        outboxRepository.save(OutboxEvent.pending(
            state.getOrderId(),
            SagaEventType.NOTIFICATION_SENT,
            KafkaTopics.NOTIFICATION_EVENTS,
            toJson(Map.of(
                "orderId", state.getOrderId(),
                "email", state.getCustomerEmail(),
                "transactionId", state.getTransactionId(),
                "amount", state.getAmount(),
                "currency", state.getCurrency()
            ))
        ));

        log.info("[STEP 3] Notification queued — orderId={}", state.getOrderId());
    }

    @Override
    public void compensate(SagaState state) {
        // Notification compensation = send cancellation email (not "unsend")
        log.warn("[COMPENSATE STEP 3] Queuing order cancellation notification — orderId={}", state.getOrderId());

        outboxRepository.save(OutboxEvent.pending(
            state.getOrderId(),
            SagaEventType.ORDER_FAILED,
            KafkaTopics.NOTIFICATION_EVENTS,
            toJson(Map.of(
                "orderId", state.getOrderId(),
                "email", state.getCustomerEmail(),
                "reason", state.getFailureReason() != null ? state.getFailureReason() : "Order cancelled"
            ))
        ));
    }

    private String toJson(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize outbox payload", e);
        }
    }
}
