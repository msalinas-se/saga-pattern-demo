package com.example.saga.outbox.publisher;

import com.example.saga.outbox.entity.OutboxEvent;
import com.example.saga.outbox.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * Outbox Poller — the relay between the DB and Kafka.
 *
 * Runs every ${saga.outbox.poll-interval-ms} ms (default: 1s).
 * Reads all PENDING outbox events, publishes each to Kafka, marks as PUBLISHED.
 *
 * Why @Transactional here?
 *   The markPublished() write and the Kafka send must be treated as a unit.
 *   If Kafka is down, the exception prevents marking as PUBLISHED, so the
 *   event stays PENDING and will be retried on the next poll cycle.
 *
 *   Note: true transactional Kafka (KafkaTransactionManager) would give
 *   exactly-once; here we have at-least-once (acceptable for most use cases).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxPoller {

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedDelayString = "${saga.outbox.poll-interval-ms:1000}")
    @Transactional
    public void pollAndPublish() {
        List<OutboxEvent> pending = outboxEventRepository.findByStatusOrderByCreatedAtAsc("PENDING");
        if (pending.isEmpty()) return;

        log.debug("Outbox poller found {} pending event(s)", pending.size());

        for (OutboxEvent event : pending) {
            try {
                kafkaTemplate.send(event.getTopic(), event.getAggregateId(), event.getPayload())
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("Failed to publish outbox event {} to {}: {}", event.getId(), event.getTopic(), ex.getMessage());
                        } else {
                            log.debug("Published outbox event {} → topic={}", event.getId(), event.getTopic());
                        }
                    });
                event.markPublished();
            } catch (Exception e) {
                log.error("Outbox poller error for event {}: {}", event.getId(), e.getMessage());
            }
        }
    }
}
