package com.example.saga.exception;

public class SagaStepException extends RuntimeException {
    public SagaStepException(String message) {
        super(message);
    }
}
