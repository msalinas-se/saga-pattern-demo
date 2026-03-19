package com.example.saga.api.dto;

import jakarta.validation.constraints.*;

import java.math.BigDecimal;

public record PlaceOrderRequest(
    @NotBlank String productId,
    @Min(1) int quantity,
    @NotNull @Positive BigDecimal amount,
    @NotBlank String currency,
    @Email @NotBlank String customerEmail
) {}
