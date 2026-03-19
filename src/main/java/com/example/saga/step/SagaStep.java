package com.example.saga.step;

import com.example.saga.domain.SagaState;

/**
 * Contract for every step in the saga.
 *
 * Each step has two responsibilities:
 *   execute()    — perform the forward action (reserve stock, charge payment, etc.)
 *   compensate() — undo the forward action if a later step fails
 *
 * The orchestrator calls execute() in order. If any step fails,
 * it calls compensate() on all previously completed steps in reverse order.
 */
public interface SagaStep {
    String name();
    void execute(SagaState state);
    void compensate(SagaState state);
}
