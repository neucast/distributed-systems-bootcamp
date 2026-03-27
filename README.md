# EventFlow: Event-Driven Architecture Platform

A comprehensive event-driven e-commerce platform built in Java 21 that demonstrates distributed systems patterns including Event Sourcing, CQRS, Saga orchestration, Change Data Capture, and real-time streaming. The project also includes a standalone Pub/Sub service with webhook delivery and a React frontend with Server-Sent Events.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Infrastructure](#infrastructure)
- [Module Breakdown](#module-breakdown)
  - [EventFlow (Main Platform)](#eventflow-main-platform)
  - [Queue Server (Pub/Sub Service)](#queue-server-pubsub-service)
  - [Frontend (React SPA)](#frontend-react-spa)
- [EventBus: The Central Messaging Abstraction](#eventbus-the-central-messaging-abstraction)
- [Bounded Contexts](#bounded-contexts)
- [Order Lifecycle (Event Flow)](#order-lifecycle-event-flow)
- [Change Data Capture (CDC)](#change-data-capture-cdc)
- [CQRS (Command Query Responsibility Segregation)](#cqrs-command-query-responsibility-segregation)
- [Event Sourcing](#event-sourcing)
- [Saga Pattern (Distributed Transactions)](#saga-pattern-distributed-transactions)
- [Search: Full-Text and Semantic](#search-full-text-and-semantic)
- [Server-Sent Events (Real-Time)](#server-sent-events-real-time)
- [Webhook Delivery (Queue Server)](#webhook-delivery-queue-server)
- [Dead Letter Handling](#dead-letter-handling)
- [REST API Reference](#rest-api-reference)
- [Database Schema](#database-schema)
- [Getting Started](#getting-started)

---

## Architecture Overview

```
                          ┌─────────────────────────────────────────────────┐
                          │               EventFlow Platform                │
                          │                  (Port 8090)                    │
                          │                                                 │
                          │  ┌─────────┐  ┌───────────┐  ┌──────────┐     │
                          │  │  Order   │  │ Inventory │  │ Payment  │     │
                          │  │ Context  │  │  Context  │  │ Context  │     │
                          │  └────┬─────┘  └─────┬─────┘  └────┬─────┘     │
                          │       │              │             │           │
                          │       ▼              ▼             ▼           │
                          │  ┌─────────────────────────────────────────┐   │
                          │  │          EventBus (Abstraction)         │   │
                          │  │   Kafka │ RabbitMQ │ InMemory           │   │
                          │  └──────┬──────────┬──────────┬────────────┘   │
                          │         │          │          │               │
                          │    ┌────▼───┐ ┌────▼────┐ ┌──▼──────────┐   │
                          │    │Shipping│ │  CQRS   │ │EventSourcing│   │
                          │    │Context │ │Projection│ │  Store      │   │
                          │    └────────┘ └─────────┘ └─────────────┘   │
                          │                                              │
                          │  ┌────────┐ ┌────────┐ ┌──────┐ ┌───────┐  │
                          │  │Catalog │ │ Search │ │ Saga │ │Backup │  │
                          │  │  CDC   │ │OpenSrch│ │Orchst│ │Restic │  │
                          │  └────────┘ └────────┘ └──────┘ └───────┘  │
                          └─────────────────────────────────────────────┘
                                           │
          ┌────────────────────────────────┼─────────────────────────┐
          ▼                                ▼                         ▼
   ┌──────────────┐              ┌──────────────┐          ┌──────────────┐
   │    Kafka     │              │  SQL Server  │          │  OpenSearch  │
   │  (KRaft)     │              │   (MSSQL)    │          │   (9200)     │
   │   (9092)     │              │   (1433)     │          └──────────────┘
   └──────────────┘              └──────────────┘
          │
          ▼
   ┌──────────────┐              ┌──────────────┐
   │  RabbitMQ    │              │   Frontend   │
   │ (5672/15672) │              │  React+Vite  │
   └──────────────┘              │  (SSE hooks) │
                                 └──────────────┘
```

The platform follows **hexagonal architecture** within each bounded context and uses **choreography-based** event communication (no direct cross-context calls). All inter-context communication flows through the `EventBus` abstraction.

---

## Infrastructure

All services are orchestrated with Docker Compose:

| Service | Image | Port | Purpose |
|---------|-------|------|---------|
| **EventFlow App** | `eventflow` | 8090 → 8080 | Main platform |
| **Kafka** | `apache/kafka:3.9.0` | 9092 | Message broker (KRaft mode, no Zookeeper) |
| **RabbitMQ** | `rabbitmq:4.1-management` | 5672, 15672 | Alternative message broker |
| **SQL Server** | `mssql/server:2022-latest` | 1433 | Relational store (products, events, read models) |
| **OpenSearch** | `opensearch:2.19.0` | 9200 | Full-text + vector search |
| **sqlserver-init** | `mssql/server:2022-latest` | — | Runs `init.sql` on first boot |

```bash
docker compose up -d    # Start everything
```

### Environment Variables

| Variable | Options | Default |
|----------|---------|---------|
| `BROKER` | `kafka`, `rabbitmq`, `in-memory` | `rabbitmq` |
| `CDC_STRATEGY` | `polling`, `native`, `trigger-outbox` | `native` |
| `KAFKA_BOOTSTRAP_SERVERS` | — | `kafka:9092` |
| `RABBITMQ_HOST` / `RABBITMQ_PORT` | — | `rabbitmq` / `5672` |
| `SQLSERVER_URL` | — | `jdbc:sqlserver://sqlserver:1433;...` |
| `OPENSEARCH_URL` | — | `http://opensearch:9200` |

---

## Module Breakdown

### EventFlow (Main Platform)

**Directory**: `eventflow/`

An event-driven e-commerce platform with 13 bounded contexts. Built with Jersey 3.1.9 (JAX-RS + HK2 DI), Jackson for serialization, and Grizzly as the HTTP server.

```
eventflow/src/main/java/com/edacourse/api/
├── Application.java              # Bootstrap & wiring
├── order/                        # Order management
├── inventory/                    # Stock reservation
├── payment/                      # Payment processing
├── shipping/                     # Shipment tracking
├── notification/                 # Notification dispatch
├── catalog/                      # Product catalog + CDC
├── search/                       # OpenSearch integration
├── backup/                       # Data export + Restic
├── filestream/                   # Chunked file streaming
├── cqrs/                         # Read model projections
├── eventsourcing/                # Append-only event store
├── saga/                         # Checkout saga orchestrator
├── observability/                # Event metrics
└── shared/                       # EventBus, SSE, DI config
```

Each context follows hexagonal architecture:

```
<context>/
  domain/          # Models, events, repository interfaces, ports
  application/     # Services, DTOs
  infrastructure/  # Repository impls, subscribers, adapters
  interfaces/      # REST resources, SSE endpoints
```

### Queue Server (Pub/Sub Service)

**Directory**: `queue-server/`

A standalone Pub/Sub service with channels, subscriptions, webhook delivery, and HMAC-signed payloads. Runs on port 8080 with its own Jersey application.

```
queue-server/src/main/java/com/edacourse/pubsub/
├── Application.java
└── channel/
    ├── model/         # Channel, Message, Subscription, DeliveryRecord
    ├── repository/    # Repository interfaces
    ├── service/       # ChannelService, PublishService, SubscriptionService
    ├── rest/          # REST resources
    ├── config/        # AppBinder, ObjectMapperProvider
    └── infrastructure/
        ├── dispatcher/   # WebhookDispatcher (retry + backoff)
        ├── messaging/    # KafkaEventBus
        ├── persistance/  # SQL Server repositories
        └── security/     # HmacSigner, HmacSignerService
```

### Frontend (React SPA)

**Directory**: `frontend/`

React + Vite SPA with custom `useSSE` hook for real-time event streaming via `EventSource` API. Components include `OrderDashboard` and `InventoryPanel`.

---

## EventBus: The Central Messaging Abstraction

The `EventBus` interface is the backbone of all inter-context communication:

```java
public interface EventBus extends AutoCloseable {
    void publish(String topic, Object event);
    void publish(String topic, Object event, String partitionKey);
    <T> void subscribe(String topic, Class<T> eventType, EventHandler<T> handler, String consumerGroup);
    void close();
}
```

### Class Diagram

```
              ┌──────────────────────┐
              │    <<interface>>      │
              │      EventBus        │
              │──────────────────────│
              │ +publish(topic, evt) │
              │ +subscribe(topic,    │
              │   type, handler, grp)│
              │ +close()             │
              └──────────┬───────────┘
                         │ implements
          ┌──────────────┼──────────────┐
          ▼              ▼              ▼
   ┌─────────────┐┌─────────────┐┌─────────────┐
   │KafkaEventBus││RabbitMQEvent││InMemoryEvent│
   │             ││    Bus      ││    Bus      │
   │─────────────││─────────────││─────────────│
   │idempotent   ││topic exchng ││ConcurrentHM │
   │acks=all     ││dead-letter  ││synchronous  │
   │DLQ via .dlq ││exchange/DLX ││in-process   │
   └─────────────┘└─────────────┘└─────────────┘
          │              │
          ▼              ▼
   ┌─────────────────────────────┐
   │    <<interface>>            │
   │   DeadLetterHandler         │
   │─────────────────────────────│
   │ +onDeadLetter(topic, type,  │
   │   handler)                  │
   └─────────────────────────────┘
```

**Selection** at startup via `EventBusFactory`:

```java
EventBus eventBus = EventBusFactory.create(serializer);
// Reads BROKER env var: "kafka" | "rabbitmq" | "in-memory" (default)
```

### Implementation Details

| Implementation | Transport | Consumer Model | Dead Letters |
|----------------|-----------|---------------|--------------|
| **KafkaEventBus** | Kafka topics | Daemon thread per subscription, polls every 100ms | `.dlq` suffix topic |
| **RabbitMQEventBus** | Topic exchanges | `basicConsume` with manual ack/nack, prefetch=1 | Dead-letter exchange (`.dlx`) → `.dlq` queue |
| **InMemoryEventBus** | `ConcurrentHashMap` | Synchronous handler invocation | Not supported |

---

## Bounded Contexts

```
┌──────────────────────────────────────────────────────────────────┐
│                       EventFlow Contexts                         │
├────────────────┬────────────────┬────────────────┬───────────────┤
│  order         │  inventory     │  payment       │  shipping     │
│  (in-memory)   │  (in-memory)   │  (in-memory)   │  (in-memory)  │
├────────────────┼────────────────┼────────────────┼───────────────┤
│  catalog       │  search        │  notification  │  backup       │
│  (SQL Server)  │  (OpenSearch)  │  (logging)     │  (SQL+Restic) │
├────────────────┼────────────────┼────────────────┼───────────────┤
│  cqrs          │  eventsourcing │  saga          │  observability│
│  (SQL Server)  │  (SQL Server)  │  (in-memory)   │  (in-memory)  │
├────────────────┼────────────────┼────────────────┼───────────────┤
│  filestream    │                │                │               │
│  (Kafka chunks)│                │                │               │
└────────────────┴────────────────┴────────────────┴───────────────┘
```

### Subscriber → Topic Mapping

| Subscriber | Topics Consumed | Action |
|------------|----------------|--------|
| `InventorySubscriber` | `orders.created`, `orders.canceled` | Reserves/releases stock → publishes `inventory.reserved` or `inventory.insufficient` |
| `PaymentSubscriber` | `inventory.reserved` | Processes payment → publishes `payment.completed` or `payment.failed` |
| `ShippingSubscriber` | `payment.completed` | Arranges shipment → publishes `shipping.shipped` |
| `NotificationSubscriber` | Multiple order topics | Logs notifications |
| `SearchSubscriber` | `products.changed` | Indexes/deletes products in OpenSearch |
| `BackupSubscriber` | Order events | Triggers backup export |
| `OrderProjection` | 7 order topics | Updates CQRS read model |
| `EventStoreSubscriber` | Order events | Appends to event store |
| `MetricsCollectorSubscriber` | All topics | Collects event metrics |
| `SseBridgeSubscriber` | All topics | Broadcasts to SSE clients |
| `CheckoutSagaOrchestrator` | 5 order topics | Advances/compensates saga steps |

---

## Order Lifecycle (Event Flow)

The core business flow uses choreography-based event chaining. No service calls another directly—each reacts to events published by others.

### Sequence Diagram

```
  Client          OrderService    InventorySubscriber  PaymentSubscriber  ShippingSubscriber
    │                  │                   │                  │                  │
    │ POST /api/orders │                   │                  │                  │
    │─────────────────>│                   │                  │                  │
    │                  │                   │                  │                  │
    │                  │ publish            │                  │                  │
    │                  │ "orders.created"   │                  │                  │
    │                  │──────────────────>│                   │                  │
    │                  │                   │                   │                  │
    │                  │                   │ reserveStock()    │                  │
    │                  │                   │ publish           │                  │
    │                  │                   │ "inventory.reserved"                 │
    │                  │                   │──────────────────>│                  │
    │                  │                   │                   │                  │
    │                  │                   │                   │ processPayment() │
    │                  │                   │                   │ publish          │
    │                  │                   │                   │ "payment.completed"
    │                  │                   │                   │─────────────────>│
    │                  │                   │                   │                  │
    │                  │                   │                   │                  │ arrangeShipping()
    │                  │                   │                   │                  │ publish
    │                  │                   │                   │                  │ "shipping.shipped"
    │                  │                   │                   │                  │──────┐
    │                  │                   │                   │                  │      │
    │                  │                   │                   │                  │<─────┘
```

### Event Chain

```
POST /api/orders
       │
       ▼
  orders.created ────────┬───────────┬───────────┬───────────┬──────────┐
       │                 │           │           │           │          │
       ▼                 ▼           ▼           ▼           ▼          ▼
  Inventory         Notification  CQRS       EventStore   Saga     SSE
  Subscriber        Subscriber    Projection  Subscriber   Orch.   Bridge
       │
       ▼
  inventory.reserved ───┬───────────┬───────────┬──────────┐
       │                │           │           │          │
       ▼                ▼           ▼           ▼          ▼
  Payment           CQRS        EventStore   Saga       SSE
  Subscriber        Projection  Subscriber   Orch.      Bridge
       │
       ▼
  payment.completed ───┬───────────┬───────────┬──────────┐
       │               │           │           │          │
       ▼               ▼           ▼           ▼          ▼
  Shipping          CQRS        EventStore   Saga       SSE
  Subscriber        Projection  Subscriber   Orch.      Bridge
       │
       ▼
  shipping.shipped ────┬───────────┬───────────┬──────────┐
                       │           │           │          │
                       ▼           ▼           ▼          ▼
                    CQRS        EventStore   Saga       SSE
                    Projection  Subscriber   Completed   Bridge
```

### Order State Machine

```
                 ┌──────────┐
                 │ CREATED  │
                 └────┬─────┘
                      │
            ┌─────────┴──────────┐
            ▼                    ▼
   ┌────────────────┐   ┌───────────────┐
   │INV. RESERVED   │   │INV. INSUFFICIENT│
   └────────┬───────┘   └───────────────┘
            │
      ┌─────┴──────┐
      ▼            ▼
 ┌─────────┐ ┌──────────────┐
 │  PAID   │ │PAYMENT_FAILED│
 └────┬────┘ └──────────────┘
      │
      ▼
 ┌─────────┐
 │ SHIPPED │
 └─────────┘

 (CANCELLED possible at any point via PUT /api/orders/{id}/cancel)
```

---

## Change Data Capture (CDC)

The catalog context uses CDC to detect changes in the `products` SQL Server table and publish `ProductChangedEvent` events to the `products.changed` topic.

### Strategy Comparison

```
┌─────────────────────┬──────────────────────┬──────────────────────┐
│  PollingCdcStrategy  │  NativeCdcStrategy   │ TriggerOutboxStrategy│
├─────────────────────┼──────────────────────┼──────────────────────┤
│ Polls updated_at     │ SQL Server CDC LSN   │ DB trigger →         │
│ every 5 seconds      │ fn_cdc_get_all_      │ product_outbox table │
│                      │ changes every 5s     │ polled every 5s      │
├─────────────────────┼──────────────────────┼──────────────────────┤
│ Simple, any DB       │ Low latency, native  │ Transactional        │
│ Up to 5s latency     │ Requires CDC enabled │ consistency          │
│                      │ on DB + table        │ Most reliable        │
└─────────────────────┴──────────────────────┴──────────────────────┘
```

### CDC Flow

```
  Product Table (SQL Server)
        │
        │ (change detected by strategy)
        ▼
  ┌──────────────┐     publish      ┌─────────────────┐
  │ CdcStrategy  │ ──────────────> │ products.changed  │
  │ (polling/    │                  │    (topic)        │
  │  native/     │                  └────────┬──────────┘
  │  trigger)    │                           │
  └──────────────┘                           ▼
                                    ┌────────────────┐
                                    │SearchSubscriber │
                                    │ → OpenSearch    │
                                    │   index/delete  │
                                    └────────────────┘
```

Selected at startup via `CDC_STRATEGY` env var. Interface:

```java
public interface CdcStrategy extends AutoCloseable {
    void start(EventBus eventBus, String topic);
    String getName();
    void close();
}
```

---

## CQRS (Command Query Responsibility Segregation)

Separates the write model (Order domain) from the read model (denormalized `order_read_model` table in SQL Server).

### Architecture

```
                    WRITE SIDE                          READ SIDE
              ┌──────────────────┐              ┌──────────────────┐
              │  OrderResource   │              │   CqrsResource   │
              │ POST /api/orders │              │GET /api/cqrs/    │
              │ PUT  /cancel     │              │    orders        │
              └───────┬──────────┘              └───────┬──────────┘
                      │                                 │
                      ▼                                 ▼
              ┌──────────────────┐              ┌──────────────────┐
              │  OrderService    │              │ OrderQueryService│
              │  (in-memory)     │              │ (SQL Server)     │
              └───────┬──────────┘              └───────┬──────────┘
                      │                                 ▲
                      │ publish                         │ query
                      ▼                                 │
              ┌──────────────────┐              ┌──────────────────┐
              │   EventBus       │──────────────│ OrderProjection  │
              │ orders.created   │  subscribe   │ (7 topics)       │
              │ inventory.*      │              │                  │
              │ payment.*        │              │ → insert/update  │
              │ shipping.*       │              │   read model     │
              └──────────────────┘              └──────────────────┘
```

The `OrderProjection` subscribes to all 7 order-related topics and projects each event into the `order_read_model` table:

| Event | Read Model Status |
|-------|-------------------|
| `orders.created` | INSERT with CREATED |
| `inventory.reserved` | INVENTORY_RESERVED |
| `inventory.insufficient` | INVENTORY_FAILED |
| `payment.completed` | PAID |
| `payment.failed` | PAYMENT_FAILED |
| `shipping.shipped` | SHIPPED + tracking number |
| `orders.canceled` | CANCELLED |

---

## Event Sourcing

All order events are stored as an immutable, append-only log in the `event_store` SQL Server table.

### Architecture

```
  OrderService                EventStoreSubscriber           SqlServerEventStore
       │                              │                              │
       │ publish(orders.created)      │                              │
       │─────────────────────────────>│                              │
       │                              │ append(streamId=orderId,     │
       │                              │   aggregateType="Order",     │
       │                              │   eventType, payload)        │
       │                              │─────────────────────────────>│
       │                              │                              │
       │                              │        ┌─────────────────────┤
       │                              │        │ Optimistic Concurrency:
       │                              │        │ UNIQUE(stream_id,
       │                              │        │   stream_position)
       │                              │        │                     │
       │                              │        │ On conflict → throws│
       │                              │        │ ConcurrentModification
       │                              │        │ Exception           │
       │                              │        └─────────────────────┤
```

### Key Concepts

- **Stream**: Identified by `stream_id` (orderId). Each stream has ordered `stream_position` values.
- **Optimistic Concurrency**: Unique constraint on `(stream_id, stream_position)`. If two writers try to append the same position, one gets `ConcurrentModificationException`.
- **Snapshots**: `OrderSnapshot` stored in `order_snapshots` table using SQL `MERGE` (upsert). Avoids replaying the full event history.
- **Replay**: `getEvents(streamId)` returns all events ordered by `stream_position`. `getEventsAfter(streamId, afterGlobalPosition)` supports incremental replay after a snapshot.

### Event Store Schema

```sql
CREATE TABLE event_store (
    global_position BIGINT IDENTITY(1,1) PRIMARY KEY,
    stream_id       VARCHAR(100) NOT NULL,
    stream_position INT          NOT NULL,
    aggregate_type  VARCHAR(100) NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    payload         NVARCHAR(MAX) NOT NULL,
    metadata        NVARCHAR(MAX) DEFAULT '{}',
    occurred_at     DATETIME2 DEFAULT GETDATE(),
    CONSTRAINT uq_stream_position UNIQUE (stream_id, stream_position)
);
```

---

## Saga Pattern (Distributed Transactions)

The `CheckoutSagaOrchestrator` coordinates the checkout flow across multiple services with compensating transactions on failure.

### Saga Flow (Happy Path)

```
  Client        SagaOrchestrator    InventorySub.    PaymentSub.     ShippingSub.
    │                 │                  │                │                │
    │ POST /api/      │                  │                │                │
    │ sagas/{orderId} │                  │                │                │
    │────────────────>│                  │                │                │
    │                 │                  │                │                │
    │                 │ saga.step.completed               │                │
    │                 │ (CHECKOUT_STARTED)                │                │
    │                 │                  │                │                │
    │                 │ inventory.reserved                │                │
    │                 │<─────────────────│                │                │
    │                 │                  │                │                │
    │                 │ saga.step.completed               │                │
    │                 │ (RESERVE_INVENTORY)               │                │
    │                 │                  │                │                │
    │                 │           payment.completed       │                │
    │                 │<─────────────────────────────────│                │
    │                 │                  │                │                │
    │                 │ saga.step.completed               │                │
    │                 │ (PROCESS_PAYMENT)                 │                │
    │                 │                  │                │                │
    │                 │                       shipping.shipped             │
    │                 │<──────────────────────────────────────────────────│
    │                 │                  │                │                │
    │                 │ saga.completed   │                │                │
    │                 │ (duration ms)    │                │                │
```

### Compensation Flow (Payment Failure)

```
  SagaOrchestrator         PaymentSub.          InventorySub.
        │                       │                     │
        │  payment.failed       │                     │
        │<──────────────────────│                     │
        │                       │                     │
        │  Compensate:          │                     │
        │  inventory.release.   │                     │
        │  requested            │                     │
        │────────────────────────────────────────────>│
        │                       │                     │
        │  saga.failed          │                     │  Release stock
        │  (compensations:      │                     │
        │   [RELEASE_INVENTORY])│                     │
```

### Saga State Machine

```
  STARTED ──────────────> INVENTORY_RESERVED ──────> PAYMENT_COMPLETED ──────> COMPLETED
     │                          │                          │
     │ inventory.               │                          │
     │ insufficient             │ payment.failed           │
     ▼                          ▼                          │
  FAILED                     FAILED                        │
  (no compensation)     (compensate: release inventory)    │
                                                           ▼
                                                       COMPLETED
```

---

## Search: Full-Text and Semantic

The search context provides three query modes over OpenSearch:

```
┌─────────────┐     products.changed      ┌──────────────────────┐
│   Catalog    │ ────────────────────────> │  SearchSubscriber    │
│  (SQL Server)│     (via CDC)            │  → SearchService     │
└─────────────┘                           │  → OpenSearch index  │
                                          └──────────────────────┘
                                                    │
                                          ┌─────────┴─────────────┐
                                          ▼                       ▼
                                   ┌─────────────┐       ┌──────────────────┐
                                   │  Text Search │       │ Semantic Search  │
                                   │ multi_match  │       │  knn (vector)    │
                                   │ + fuzziness  │       │ 128-dim trigram  │
                                   └─────────────┘       │ embeddings       │
                                          │               └──────────────────┘
                                          ▼
                                   ┌─────────────┐
                                   │Hybrid Search│
                                   │ text+vector │
                                   └─────────────┘
```

The `TrigramEmbeddingGenerator` creates 128-dimensional vectors by hashing 3-character substrings and L2-normalizing—a deterministic approach that requires no external ML model.

---

## Server-Sent Events (Real-Time)

```
  Browser                  EventSseResource          EventSseBroadcaster         EventBus
    │                           │                           │                       │
    │ GET /api/events           │                           │                       │
    │ Last-Event-ID: 42         │                           │                       │
    │──────────────────────────>│                           │                       │
    │                           │ register(sink, "42")      │                       │
    │                           │──────────────────────────>│                       │
    │                           │                           │ replay events > 42    │
    │<──────────────────────────│──── (SSE: event 43, 44..) │                       │
    │                           │                           │                       │
    │                           │                           │  event published      │
    │                           │                           │<──────────────────────│
    │<──────────────────────────│───── (SSE: new event)     │                       │
```

- **`EventSseBroadcaster`**: Maintains a ring buffer of 100 events. On reconnect, replays events after the client's `Last-Event-ID`.
- **`SseBridgeSubscriber`**: Subscribes to all EventBus topics and forwards to SSE clients.
- **Frontend `useSSE` hook**: React hook using native `EventSource` API with auto-cleanup.

SSE Endpoints:
- `GET /api/orders/events` — Order-specific events
- `GET /api/events` — All platform events

---

## Webhook Delivery (Queue Server)

The Queue Server's `WebhookDispatcher` delivers messages to subscriber webhooks with HMAC signing and retry logic.

### Delivery Flow

```
  Publisher              PublishService         Kafka              WebhookDispatcher
     │                        │                  │                       │
     │ POST /api/publish      │                  │                       │
     │ {channel, payload}     │                  │                       │
     │───────────────────────>│                  │                       │
     │                        │ publish to       │                       │
     │                        │ "pubsub.{channel}"                      │
     │                        │─────────────────>│                       │
     │                        │                  │ consume (regex:       │
     │                        │                  │  pubsub\..*)          │
     │                        │                  │──────────────────────>│
     │                        │                  │                       │
     │                        │                  │        ┌──────────────┤
     │                        │                  │        │ For each     │
     │                        │                  │        │ subscriber:  │
     │                        │                  │        │              │
     │                        │                  │        │  HMAC sign   │
     │                        │                  │        │  payload     │
     │                        │                  │        │              │
     │                        │                  │        │  POST webhook│
     │                        │                  │        │  + headers:  │
     │                        │                  │        │  X-PubSub-   │
     │                        │                  │        │   Signature  │
     │                        │                  │        │   Channel    │
     │                        │                  │        │   Timestamp  │
     │                        │                  │        │   Sub-Id     │
     │                        │                  │        │              │
     │                        │                  │        │  Retry on 5xx│
     │                        │                  │        │  (3 attempts,│
     │                        │                  │        │   exp backoff│
     │                        │                  │        │   1s → 2s →  │
     │                        │                  │        │   4s)        │
     │                        │                  │        └──────────────┤
```

- **10-thread delivery pool** for concurrent webhook delivery
- **Client errors (4xx)**: No retry
- **Server errors (5xx)**: Up to 3 retries with exponential backoff (1s, 2s, 4s)
- All delivery attempts logged to `delivery_log` table

---

## Dead Letter Handling

Both Kafka and RabbitMQ implementations support dead letter queues for failed message processing:

```
  Normal Topic                    Dead Letter
  ┌────────────┐                  ┌────────────────┐
  │orders.created│                │orders.created.dlq│   (Kafka)
  └──────┬──────┘                 └────────────────┘
         │ handler throws
         │ exception
         ▼
  ┌────────────────┐    nack     ┌─────────────────────┐
  │ RabbitMQ queue │ ──────────> │ orders.created.dlx   │  (RabbitMQ)
  │ (x-dead-letter │             │ (fanout exchange)    │
  │  -exchange set) │            │ → orders.created.dlq │
  └────────────────┘             └─────────────────────┘
```

Register a DLQ handler:

```java
if (eventBus instanceof DeadLetterHandler dlh) {
    dlh.onDeadLetter("orders.created", String.class, event ->
        System.err.println("[DLQ] Lost message: " + event));
}
```

---

## REST API Reference

### EventFlow (Port 8090)

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/orders` | Create a new order |
| `PUT` | `/api/orders/{id}/cancel` | Cancel an order |
| `GET` | `/api/orders/events` | SSE stream (order events) |
| `GET` | `/api/events` | SSE stream (all events) |
| `GET` | `/api/catalog/products` | List products |
| `POST` | `/api/catalog/products` | Create a product |
| `GET` | `/api/cqrs/orders` | Query order read model |
| `GET` | `/api/eventsourcing/orders/{id}` | Reconstruct order from events |
| `GET` | `/api/eventsourcing/orders/{id}/history` | Order event history |
| `POST` | `/api/sagas/{orderId}` | Start checkout saga |
| `GET` | `/api/sagas/{sagaId}` | Get saga state |
| `GET` | `/api/search/text?q=` | Full-text search |
| `GET` | `/api/search/semantic?q=` | Semantic vector search |
| `GET` | `/api/search/hybrid?q=` | Combined text + vector search |
| `POST` | `/api/files/upload` | Upload file (chunked streaming) |
| `GET` | `/api/inventory` | List inventory |
| `GET` | `/api/observability/metrics` | Event metrics |
| `GET/POST` | `/api/backups` | Backup operations |

### Queue Server (Port 8080)

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/channels` | Create a channel |
| `POST` | `/api/publish` | Publish message to channel |
| `POST` | `/api/subscribe` | Subscribe webhook to channel |
| `POST` | `/api/webhooks/deliver` | Test webhook delivery |

---

## Database Schema

### EventFlow (SQL Server — `eventflow` database)

```sql
-- Product catalog
products (id, name, description, price, category, stock, created_at, updated_at)

-- CDC outbox (trigger-based strategy)
product_outbox (id, product_id, operation, processed, created_at)

-- Event sourcing
event_store (global_position PK, stream_id, stream_position, aggregate_type,
             event_type, payload, metadata, occurred_at)
  UNIQUE (stream_id, stream_position)

-- Event sourcing snapshots
order_snapshots (order_id PK, status, customer_id, total_amount,
                 tracking_number, version, snapshot_at)

-- CQRS read model
order_read_model (order_id PK, customer_id, status, status_label,
                  total_amount, tracking_number, item_count,
                  items_summary, created_at, last_updated_at, event_count)

-- Saga state
saga_state (saga_id PK, order_id, status, current_step,
            completed_steps, failure_reason, started_at, completed_at)
```

Database triggers:
- `trg_products_insert` — Captures INSERT operations into `product_outbox`
- `trg_products_update` — Captures UPDATE operations into `product_outbox`

### Queue Server (SQL Server — `pubsub` database)

```sql
channels      (id, name UNIQUE, description, created_at)
subscriptions (id, channel_id FK, webhook_url, secret, active, created_at)
messages      (id, channel_id FK, payload, publisher_id, published_at)
delivery_log  (id, message_id, subscription_id, channel_name, webhook_url,
               status, http_status, attempt, error_message, delivered_at)
```

---

## Getting Started

### Prerequisites

- Java 21
- Maven 3.8+
- Docker & Docker Compose

### Build & Run

```bash
# Build the EventFlow fat JAR
cd eventflow
mvn clean package

# Build the Queue Server fat JAR
cd queue-server
mvn clean package

# Start all infrastructure + application
docker compose up -d
```

### Run Tests

```bash
cd eventflow
mvn clean test                   # All tests
mvn test -Dtest=OrderServiceTest # Single test class
```

### Create an Order

```bash
curl -X POST http://localhost:8090/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cust-001",
    "items": [
      {
        "productId": "prod-001",
        "productName": "Laptop",
        "price": 999.99,
        "quantity": 1
      }
    ]
  }'
```

This triggers the full event chain: `orders.created` → `inventory.reserved` → `payment.completed` → `shipping.shipped`, with each event updating the CQRS read model, event store, saga state, and SSE streams in real time.

### Watch Events in Real Time

```bash
curl -N http://localhost:8090/api/events
```

### Query CQRS Read Model

```bash
curl http://localhost:8090/api/cqrs/orders
```

### View Order Event History (Event Sourcing)

```bash
curl http://localhost:8090/api/eventsourcing/orders/{orderId}/history
```
