# Saga Pattern Demo

**Saga Orchestration** with compensating transactions for e-commerce, built with Spring Boot 3 + Java 21 + Kafka.

## What This Demonstrates

A saga coordinates a multi-step distributed transaction where each step can fail independently. Unlike a traditional ACID transaction, there is no global rollback — instead, each step defines a **compensating transaction** that undoes its work.

```
Happy Path:
  ┌──────────────┐    ┌─────────────────┐    ┌──────────────────┐    ┌───────────────────┐
  │ PlaceOrder   │───▶│ ReserveStock    │───▶│ ProcessPayment   │───▶│ SendNotification  │
  │ (API call)   │    │ (Step 1)        │    │ (Step 2)         │    │ (Step 3)          │
  └──────────────┘    └─────────────────┘    └──────────────────┘    └───────────────────┘
                             ✅ RES-XXXX              ✅ TXN-XXXX             ✅ Email queued

Compensation (Payment fails):
  ┌──────────────┐    ┌─────────────────┐    ┌──────────────────┐
  │ PlaceOrder   │───▶│ ReserveStock    │───▶│ ProcessPayment   │──✗ FAILED
  └──────────────┘    └─────────────────┘    └──────────────────┘
                             ⬇ compensate()
                      Cancel Reservation ◀── (Step 1 rollback)
```

## Architecture

```
REST API
  └── OrderSagaController
        └── SagaOrchestrator          ← executes steps in order, triggers compensation
              ├── ReserveStockStep    ← Step 1: reserve inventory
              ├── ProcessPaymentStep  ← Step 2: charge customer (most likely to fail)
              └── SendNotificationStep← Step 3: send confirmation email

Each step writes to:
  ├── SagaState (PostgreSQL)          ← current status, crash recovery
  └── OutboxEvent (PostgreSQL)        ← event payload, same transaction

OutboxPoller (every 1s)
  └── reads PENDING outbox events → publishes to Kafka → marks PUBLISHED
```

## Key Concepts

| Concept | Implementation |
|---------|---------------|
| **Saga Orchestrator** | `SagaOrchestrator` — central coordinator, executes steps and manages compensation |
| **Compensating Transaction** | Each `SagaStep.compensate()` — undoes the step's work (cancel reservation, issue refund) |
| **Saga State** | `saga_state` table — persists current step/status for crash recovery |
| **Outbox Pattern** | `outbox_event` table — events written in same DB transaction, published to Kafka async |
| **At-least-once Delivery** | `OutboxPoller` — retries PENDING events until Kafka ack received |
| **Idempotent Producer** | `enable.idempotence=true` + `acks=all` — no duplicate Kafka messages |

## Outbox Pattern — Why It Matters

```
❌ Without Outbox (dual-write problem):
   1. Update DB  ✅
   2. Crash 💥
   3. Kafka event never sent → downstream services never notified

✅ With Outbox:
   1. Update DB + write to outbox_event (ONE transaction)  ✅
   2. Crash 💥
   3. App restarts → OutboxPoller finds PENDING event → publishes to Kafka ✅
```

## Project Structure

```
src/main/java/com/example/saga/
├── saga/
│   └── orchestrator/SagaOrchestrator.java   # core saga logic
├── step/
│   ├── SagaStep.java                         # interface: execute() + compensate()
│   ├── inventory/ReserveStockStep.java       # Step 1
│   ├── payment/ProcessPaymentStep.java       # Step 2 (configurable failure rate)
│   └── notification/SendNotificationStep.java# Step 3
├── outbox/
│   ├── entity/OutboxEvent.java               # outbox table entity
│   ├── repository/OutboxEventRepository.java
│   └── publisher/OutboxPoller.java           # scheduled poller
├── domain/
│   ├── SagaState.java                        # persisted saga state
│   ├── SagaStatus.java                       # STARTED → COMPLETED | COMPENSATED | FAILED
│   └── SagaStateRepository.java
├── event/
│   ├── SagaEventType.java                    # all event type constants
│   └── KafkaTopics.java                      # topic names
├── api/
│   └── OrderSagaController.java              # REST endpoints
└── config/SagaConfig.java                    # step order + Kafka topics
```

## Running Locally

### 1. Start infrastructure

```bash
cd docker
docker-compose up -d
```

This starts: PostgreSQL (5432) + Kafka (9092) + Kafka UI (8090)

### 2. Run the app

```bash
./mvnw spring-boot:run
```

### 3. Place an order

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "productId": "PROD-001",
    "quantity": 2,
    "amount": 99.99,
    "currency": "USD",
    "customerEmail": "user@example.com"
  }'
```

### 4. Check saga status

```bash
# Replace with the orderId from the response above
curl http://localhost:8080/api/orders/ABC12345

# List all sagas
curl http://localhost:8080/api/orders
```

### 5. Simulate payment failures (observe compensation)

```bash
# Set 80% payment failure rate
curl -X POST "http://localhost:8080/api/orders/simulate/payment-failure?rate=80"

# Place several orders — most will be COMPENSATED
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"productId":"PROD-002","quantity":1,"amount":49.99,"currency":"USD","customerEmail":"fail@example.com"}'

# Observe compensation in logs:
# [STEP 1] Stock reserved — reservationId=RES-XXXXXX
# [STEP 2] FAILED — Payment declined
# [COMPENSATE STEP 1] Cancelling stock reservation — reservationId=RES-XXXXXX

# Restore healthy state
curl -X POST "http://localhost:8080/api/orders/simulate/payment-failure?rate=0"
```

### 6. Observe Kafka events

Open **Kafka UI** at http://localhost:8090

Topics:
- `order-events` — OrderCreated, OrderCompleted, OrderFailed
- `inventory-events` — StockReserved, StockReservationCancelled
- `payment-events` — PaymentProcessed, PaymentFailed
- `notification-events` — NotificationSent, OrderFailed

### 7. Check Outbox table

```bash
docker exec -it $(docker ps -q -f name=postgres) psql -U saga -d sagadb \
  -c "SELECT aggregate_id, event_type, status, created_at FROM outbox_event ORDER BY created_at DESC LIMIT 20;"
```

## Saga Status Flow

```
STARTED
  ├── STOCK_RESERVED
  │     ├── PAYMENT_PROCESSED
  │     │     └── COMPLETED ✅
  │     └── COMPENSATING (payment failed)
  │           └── COMPENSATED ↩️
  └── COMPENSATING (stock reservation failed)
        └── COMPENSATED ↩️ (or FAILED if compensation also fails)
```

## Database Schema

```sql
-- Tracks every saga instance
saga_state (id, order_id, status, current_step, reservation_id, transaction_id, ...)

-- Outbox for at-least-once Kafka delivery
outbox_event (id, aggregate_id, event_type, topic, payload, status [PENDING|PUBLISHED])
```

## Tech Stack

- **Java 21** / **Spring Boot 3.3.4**
- **Spring Kafka** — producer + consumer
- **Spring Data JPA** + **PostgreSQL** — saga state + outbox
- **Flyway** — DB migrations
- **Lombok** — boilerplate reduction
- **Docker Compose** — Kafka + Zookeeper + PostgreSQL + Kafka UI
