package com.example.saga.api;

import com.example.saga.api.dto.PlaceOrderRequest;
import com.example.saga.api.dto.SagaResponse;
import com.example.saga.domain.SagaState;
import com.example.saga.domain.SagaStateRepository;
import com.example.saga.saga.orchestrator.SagaOrchestrator;
import com.example.saga.step.payment.ProcessPaymentStep;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderSagaController {

    private final SagaOrchestrator orchestrator;
    private final SagaStateRepository sagaStateRepository;
    private final ProcessPaymentStep processPaymentStep;

    /**
     * Place an order — kicks off the saga.
     *
     * curl -X POST http://localhost:8080/api/orders \
     *   -H "Content-Type: application/json" \
     *   -d '{"productId":"PROD-001","quantity":2,"amount":99.99,"currency":"USD","customerEmail":"user@example.com"}'
     */
    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public SagaResponse placeOrder(@Valid @RequestBody PlaceOrderRequest request) {
        SagaState state = orchestrator.execute(
            request.productId(), request.quantity(),
            request.amount(), request.currency(), request.customerEmail()
        );
        return SagaResponse.from(state);
    }

    /**
     * Get the current state of a saga by orderId.
     *
     * curl http://localhost:8080/api/orders/ABC12345
     */
    @GetMapping("/{orderId}")
    public SagaResponse getSaga(@PathVariable String orderId) {
        return sagaStateRepository.findByOrderId(orderId)
            .map(SagaResponse::from)
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Saga not found: " + orderId));
    }

    /**
     * List all saga instances (useful for observing happy vs. compensated flows).
     *
     * curl http://localhost:8080/api/orders
     */
    @GetMapping
    public List<SagaResponse> listAll() {
        return sagaStateRepository.findAll().stream()
            .map(SagaResponse::from)
            .toList();
    }

    /**
     * Control payment failure rate for live demos.
     *
     * curl -X POST "http://localhost:8080/api/orders/simulate/payment-failure?rate=80"
     */
    @PostMapping("/simulate/payment-failure")
    public Map<String, Object> setPaymentFailureRate(@RequestParam int rate) {
        processPaymentStep.setFailureRate(rate);
        return Map.of(
            "paymentFailureRate", rate + "%",
            "hint", "Place orders and watch sagas compensate in /api/orders"
        );
    }
}
