package com.example.saga;

import com.example.saga.domain.SagaStatus;
import com.example.saga.domain.SagaStateRepository;
import com.example.saga.saga.orchestrator.SagaOrchestrator;
import com.example.saga.step.payment.ProcessPaymentStep;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@ActiveProfiles("test")
class SagaOrchestratorTest {

    @Autowired
    private SagaOrchestrator orchestrator;

    @Autowired
    private SagaStateRepository sagaStateRepository;

    @Autowired
    private ProcessPaymentStep processPaymentStep;

    @BeforeEach
    void setUp() {
        processPaymentStep.setFailureRate(0); // healthy by default
    }

    @Test
    void happyPath_sagaShouldComplete() {
        var state = orchestrator.execute("PROD-001", 2, BigDecimal.valueOf(99.99), "USD", "test@example.com");

        assertThat(state.getStatus()).isEqualTo(SagaStatus.COMPLETED);
        assertThat(state.getTransactionId()).isNotNull();
        assertThat(state.getReservationId()).isNotNull();
        assertThat(state.getFailureReason()).isNull();
    }

    @Test
    void paymentFailure_sagaShouldCompensate() {
        processPaymentStep.setFailureRate(100); // always fail

        var state = orchestrator.execute("PROD-002", 1, BigDecimal.valueOf(50.00), "USD", "test@example.com");

        assertThat(state.getStatus()).isEqualTo(SagaStatus.COMPENSATED);
        assertThat(state.getFailureReason()).isNotNull();
        assertThat(state.getTransactionId()).isNull(); // payment never captured
    }

    @Test
    void sagaState_shouldBePersisted() {
        var state = orchestrator.execute("PROD-003", 3, BigDecimal.valueOf(149.99), "USD", "persist@example.com");

        var persisted = sagaStateRepository.findByOrderId(state.getOrderId());
        assertThat(persisted).isPresent();
        assertThat(persisted.get().getStatus()).isEqualTo(state.getStatus());
    }
}
