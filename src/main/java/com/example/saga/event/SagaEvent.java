package com.example.saga.event;

import java.time.Instant;
import java.util.UUID;

/**
 * Base record for all saga-related Kafka events.
 * Every event carries: what happened, to which saga, and when.
 */
public record SagaEvent(
    String eventId,
    String eventType,
    String orderId,
    String payload,
    Instant occurredAt
) {
    public static SagaEvent of(String eventType, String orderId, String payload) {
        return new SagaEvent(
            UUID.randomUUID().toString(),
            eventType,
            orderId,
            payload,
            Instant.now()
        );
    }
}
