# Distributed Event-Sourced Order Orchestration Engine

A JVM event-sourcing engine: order state is never stored directly, only derived by replaying an immutable, append-only event log. Built around CQRS (separate command/query paths), explicit per-aggregate locking to resolve concurrent write races, crash-safe replay, and a Kafka adapter that streams committed events to a separately-built read model.

![CI](https://github.com/vednk-shinde/Distributed-Event-Sourced-Order-Orchestration-Engine/actions/workflows/ci.yml/badge.svg)

## Architecture

```
CreateOrder/PayOrder/... ──▶ CommandBus ──▶ [per-orderId ReentrantLock]
                                  │              replay current state,
                                  │              validate transition,
                                  ▼              append new Event
                        PublishingEventStore
                          │              │
             1. append +  │              │ 2. then publish
                fsync     ▼              ▼
                  FileEventStore     KafkaEventPublisher ──▶ topic "order-events"
                  (local log,          (acks=all,              (keyed by orderId)
                   source of truth)     idempotent)                   │
                          │                                           ▼
                          ▼                                  KafkaEventConsumer
                    ReplayEngine                           (manual commits, dedupe
                  (startup / crash                          by sequence number)
                     recovery)                                        │
                          │                                           │
                          └──────────────▶ OrderQueryService ◀────────┘
                                             (read model)
                                                  ▲
                                      queries read ONLY from here,
                                      never from CommandBus
```

### Order lifecycle

```
NEW ──CreateOrder──▶ CREATED ──PayOrder──▶ PAID ──ShipOrder──▶ SHIPPED
                        │                   │
                        └──CancelOrder──────┴──▶ CANCELLED
```

Any other transition is rejected with `IllegalStateException` and appends nothing.

## How each guarantee is implemented

| Guarantee | Where | How |
|---|---|---|
| **Events are the only source of truth** | `core.Event`, `core.OrderAggregate` | `OrderAggregate.replay` folds the stream left-to-right; state is never persisted directly. |
| **No lost updates under concurrency** | `core.CommandBus` | One `ReentrantLock` per `orderId` (not a global lock). Under that lock the aggregate is replayed fresh, the transition validated, and the event appended — two threads can never both decide from stale state. Different orders never contend. |
| **Gap-free, per-aggregate sequence numbers** | `core.CommandBus` | The next sequence number is `lastSequenceNumber + 1` of the freshly-replayed state, so a rejected command consumes no number. |
| **Durable appends** | `core.FileEventStore` | Each append is written through a `FileChannel` and `force()`d before returning. A single write lock prevents interleaved lines. |
| **Crash-safe replay** | `core.Event.deserialize`, `core.FileEventStore` | A torn final line (crash mid-write) deserializes to `null` and is skipped. On reopen, the store terminates that torn line so the *next* append isn't glued onto it and lost as well. |
| **Idempotent replay / at-least-once delivery** | `core.OrderAggregate.apply` | Events with a sequence number `<=` the last applied one are ignored, so replaying twice or receiving a Kafka redelivery never double-applies. |
| **Commit-then-publish** | `core.PublishingEventStore` | The event is committed to the local log first, then published. Nothing downstream ever sees an uncommitted event; a failed publish fails the command loudly and can be retried safely. |
| **Ordered, durable Kafka stream** | `kafka.KafkaEventPublisher` | Records keyed by `orderId` (one order → one partition → ordered), `acks=all`, idempotent producer, synchronous send. |
| **Safe consumer lifecycle** | `kafka.KafkaEventConsumer` | Manual offset commit *after* folding into the read model. `stop()` only calls `wakeup()` (the one thread-safe `KafkaConsumer` method); the poll thread closes the consumer itself. |

The `core` package has **zero dependencies** (JDK only). Kafka lives behind the `EventPublisher` interface in the `kafka` package, so the event-sourcing / CQRS / concurrency logic can be tested and run without a broker.

## Running it

Requires **JDK 21+** and Maven.

```bash
mvn verify                                   # 38 JUnit tests + builds target/event-sourcing-engine.jar
java -jar target/event-sourcing-engine.jar   # core demo, no Kafka needed
```

Core demo output:

```
=== 1. Basic CQRS flow ===
Read model for order-1: Order{order-1, status=SHIPPED, sku=SKU-100, qty=2}

=== 2. Concurrency: racing commands against the SAME order ===
  20 attempts -> 1 succeeded, 19 rejected (expected: 1 succeeded, 19 rejected)
  Events actually persisted for order-race: 1 (expected: 1)
  Race handled correctly: exactly one CreateOrder committed under 20-way contention.

=== 3. Crash-safe replay: truncated trailing line ===
[FileEventStore] skipped 1 corrupt/truncated line(s) during replay
  Recovered state after crash: Order{order-crash, status=PAID, sku=SKU-9, qty=5}
  Replay correctly recovered state as of the last CLEAN event (PAID), ignoring the truncated one.
```

### End-to-end with a real Kafka broker

```bash
docker compose up -d --wait kafka
docker compose run --rm engine          # KafkaDemo: CommandBus -> log -> Kafka -> consumer -> read model
docker compose down
```

Or against a broker you already run:

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 java -cp target/event-sourcing-engine.jar com.example.eventsourcing.kafka.KafkaDemo
```

## Tests

| Test class | Covers |
|---|---|
| `CommandBusTest` | Legal/illegal transitions, no sequence gaps after rejections, 20-way create race (repeated 5×), pay-vs-cancel race, 50 orders in parallel |
| `FileEventStoreTest` | Ordering and filtering, persistence across reopen, torn-line skip, append-after-crash, concurrent appends never interleave |
| `ReplayEngineTest` | Full read-model rebuild, idempotent replay, crash recovery, continuing to accept commands after recovery |
| `OrderAggregateTest` | Fold logic, ignoring stale/redelivered events |
| `EventTest` | Serialization round-trip, malformed input → `null` |
| `PublishingEventStoreTest` | Publish order, rejected commands publish nothing, commit-before-publish on broker failure |
| `KafkaEventPublisherTest` | Topic/key/value via `MockProducer`, blocks until ack, broker errors surface, durability config |
| `KafkaEventConsumerTest` | Read-model folding + offset commit via `MockConsumer`, redelivery dedupe, corrupt messages skipped, cross-thread `stop()` |

CI (`.github/workflows/ci.yml`) runs the full suite and the core demo on every push/PR, then a second job runs `KafkaDemo` against a real Kafka container via Docker Compose.

## Project layout

```
src/main/java/com/example/eventsourcing/
  Main.java                  core demo (CQRS, race, crash replay)
  core/                      dependency-free engine
    Event, EventType, OrderCommand, OrderAggregate
    EventStore, FileEventStore, PublishingEventStore, EventPublisher
    CommandBus, ReplayEngine, OrderQueryService
  kafka/
    KafkaEventPublisher      EventPublisher backed by a Kafka producer
    KafkaEventConsumer       topic -> read model projection
    KafkaDemo                end-to-end run against a broker
```

## Design trade-offs and scope

- **Serialization** is a pipe-delimited line format, chosen to keep `core` dependency-free. A production system would use Avro/Protobuf with a schema registry; `Event.serialize` / `deserialize` is the single seam to change.
- **`FileEventStore.readStream` scans the whole log**, which is O(total events) per command. Fine for a demo; a real store would index by aggregate or use snapshots.
- **Commit-then-publish is not an atomic outbox.** If the process dies between the local append and the Kafka send, that event is in the log but not on the topic until something re-publishes it. A production version would add an outbox relay that tails the log and publishes anything not yet acknowledged.
- **Per-aggregate locks are in-process.** Running several writer instances would need a partitioned command router (e.g. route by `orderId` hash) or optimistic concurrency on the sequence number at the store.

## Possible next steps

1. Aggregate snapshots so replay doesn't fold the full history every time.
2. An outbox relay that republishes committed-but-unacknowledged events after a crash.
3. Optimistic concurrency (`expectedSequence`) on `EventStore.append` so multiple writer processes can share one stream safely.
