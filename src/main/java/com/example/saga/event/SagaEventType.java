package com.example.saga.event;

/**
 * All possible event types emitted during a saga execution.
 *
 * Forward events (happy path):
 *   ORDER_CREATED → STOCK_RESERVED → PAYMENT_PROCESSED → ORDER_COMPLETED
 *
 * Compensation events (rollback path):
 *   PAYMENT_FAILED → STOCK_RESERVATION_CANCELLED → ORDER_FAILED
 */
public final class SagaEventType {

    // Happy path
    public static final String ORDER_CREATED             = "OrderCreated";
    public static final String STOCK_RESERVED            = "StockReserved";
    public static final String PAYMENT_PROCESSED         = "PaymentProcessed";
    public static final String NOTIFICATION_SENT         = "NotificationSent";
    public static final String ORDER_COMPLETED           = "OrderCompleted";

    // Compensation (rollback)
    public static final String PAYMENT_FAILED            = "PaymentFailed";
    public static final String STOCK_RESERVATION_CANCELLED = "StockReservationCancelled";
    public static final String ORDER_FAILED              = "OrderFailed";

    // Compensation failure (needs human intervention)
    public static final String COMPENSATION_FAILED       = "CompensationFailed";

    private SagaEventType() {}
}
