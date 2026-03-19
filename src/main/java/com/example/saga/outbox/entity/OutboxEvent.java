package com.example.saga.outbox.entity;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Outbox Pattern — the dual-write safety net.
 *
 * Problem it solves:
 *   If we publish to Kafka and THEN write to DB, a crash in between
 *   means the DB has no record of the event. If we write DB first and
 *   then publish, a crash means the event is lost.
 *
 * Solution:
 *   Write the event to this outbox table IN THE SAME TRANSACTION as the
 *   saga state update. A separate poller reads PENDING events and publishes
 *   them to Kafka, then marks them PUBLISHED. At-least-once guaranteed.
 */
@Entity
@Table(name = "outbox_event")
@Getter
@Setter
@NoArgsConstructor
public class OutboxEvent {

    @Id
    private UUID id;

    @Column(nullable = false)
    private String aggregateId;  // orderId

    @Column(nullable = false)
    private String eventType;

    @Column(nullable = false)
    private String topic;

    @Column(nullable = false, columnDefinition = "jsonb")
    private String payload;

    @Column(nullable = false)
    private String status;  // PENDING | PUBLISHED

    @Column(nullable = false, updatable = false)
    private LocalDateTime createdAt;

    private LocalDateTime publishedAt;

    public static OutboxEvent pending(String aggregateId, String eventType, String topic, String payload) {
        OutboxEvent event = new OutboxEvent();
        event.id = UUID.randomUUID();
        event.aggregateId = aggregateId;
        event.eventType = eventType;
        event.topic = topic;
        event.payload = payload;
        event.status = "PENDING";
        event.createdAt = LocalDateTime.now();
        return event;
    }

    public void markPublished() {
        this.status = "PUBLISHED";
        this.publishedAt = LocalDateTime.now();
    }
}
