package com.example.saga.config;

import com.example.saga.step.SagaStep;
import com.example.saga.step.inventory.ReserveStockStep;
import com.example.saga.step.notification.SendNotificationStep;
import com.example.saga.step.payment.ProcessPaymentStep;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import java.util.List;

@Configuration
public class SagaConfig {

    /**
     * Defines the execution order of saga steps.
     * The orchestrator iterates this list in order and compensates in reverse.
     */
    @Bean
    public List<SagaStep> sagaSteps(ReserveStockStep reserveStock,
                                    ProcessPaymentStep processPayment,
                                    SendNotificationStep sendNotification) {
        return List.of(reserveStock, processPayment, sendNotification);
    }

    // ─── Kafka Topics ──────────────────────────────────────────────────────
    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name("order-events").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic inventoryEventsTopic() {
        return TopicBuilder.name("inventory-events").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentEventsTopic() {
        return TopicBuilder.name("payment-events").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic notificationEventsTopic() {
        return TopicBuilder.name("notification-events").partitions(3).replicas(1).build();
    }
}
