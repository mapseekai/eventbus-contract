# AGENTS.md

This file provides repository-wide guidance to AI coding agents.

## Commands

Run these commands from the workspace root. The facade enables `memory`
by default. Select its Redis support explicitly.

```bash
cargo build --workspace --locked
cargo build -p eventbus-contract --features redis --locked
cargo test --workspace --locked
cargo test --workspace --all-features --locked
cargo test --workspace --no-default-features --locked
cargo check --workspace --no-default-features --all-targets --locked
cargo test -p eventbus-redis --features watermill --locked
cargo check -p eventbus-contract --features redis --example 04_redis_backend --locked
cargo clippy --workspace --all-features --all-targets --locked -- -D warnings
cargo fmt --all --check
```

To run a single test, use `cargo test -p <package> <test_name> -- --nocapture`.
The normal suites run without external services. Only run the ignored Redis
tests with `EVENTBUS_REDIS_URL` pointing at a disposable instance. Use
`cargo test -p eventbus-redis --all-features --locked -- --ignored`. The
`04_redis_backend` example needs a live Redis instance when executed.

## Architecture

The Rust workspace has six members. `eventbus-contract` is the public facade,
`eventbus-core` defines the contracts and generic `StreamBus<B>`, and
`eventbus-memory` and `eventbus-redis` implement the backend. The workspace
also contains `eventbus-outbox` and `eventbus-integration`.

### Layer 1 — Core traits (`crates/eventbus-core/src/eventbus/mod.rs`)

The public API surface. Implement these traits to build publishers, consumers, and handlers:

- `Publisher` — `publish` / `publish_batch`
- `Subscriber` — `subscribe(cfg, handler) -> Subscription`
- `Handler` — `handle(delivery)` — user-supplied message processor
- `Delivery` provides message inspection. `DeliveryControl` consumes the handle for `ack`, `nack` or `retry`.
- `Bus = Publisher + Subscriber` (blanket impl)
- `Codec` — pluggable serialization (serialize/deserialize)

`Message` is the canonical envelope: `uid`, `topic`, `key`, `kind`, `source`, `occurred_at`, `headers`, `payload` (bytes), plus optional trace/idempotency/expiry fields.

`SubscriptionConfig` drives consumer behaviour: call `normalize_and_validate()` before use — it fills defaults then checks consistency.

### Layer 2 — Contract types (`crates/eventbus-core/src/contract/mod.rs`)

Value objects and policies with validation:

- `DeliveryGuarantee`: `AtMostOnce | AtLeastOnce | ExactlyOnce`
- `AckMode`: `Manual | AutoOnReceive | AutoOnHandlerSuccess`
- `OrderingMode`: `None | Key`
- `ConsumerBalanceMode`: `Competing | FanOut`
- `BackpressurePolicy`: `max_in_flight`, `max_pending_acks`, `max_batch_size`, `overflow_strategy`

### Layer 3 — Stream bus and backends (`crates/eventbus-core/src/stream/`)

`StreamBus<B: StreamBackend>` implements `Publisher + Subscriber`. The `StreamBackend` trait decouples the bus logic from the actual stream store:

- `MemoryStreamBackend` in `crates/eventbus-memory/src/memory.rs` requires the default `test-utils` feature.
- `RedisBackend` in `crates/eventbus-redis/src/redis.rs` is available through the facade with `redis` or `redis-watermill`.

`StreamBusOptions` configures blocking poll timeouts, idle-claim timeouts, and consumer group start position.

### Supporting modules

| Module | Purpose |
|---|---|
| `crates/eventbus-outbox/src/outbox/` | `OutboxStore` trait + `OutboxStatus` state machine (`Pending → Processing → Sent/Failed/Dead`). Used for transactional outbox pattern. |
| `crates/eventbus-outbox/src/outbox/dead_letter.rs` | `DeadLetterStore`, `DeadLetterPolicy`, `DeadLetterDecision` — configurable handling of exhausted retries |
| `crates/eventbus-outbox/src/idempotency/` | `IdempotencyStore` (simple dedup) and `IdempotencyClaimStore` (lease-based dedup) traits |
| `crates/eventbus-integration/src/integration.rs` | `IntegrationEvent` + `MessageFactory` + `EventPublisher` — thin DDD integration-event helpers |
| `crates/eventbus-outbox/src/dispatcher/` | `Dispatcher` / `Notifier` / `Listener` traits for outbox-relay workers |
| `crates/eventbus-core/src/contract/message.rs` | Standard header constants (`HEADER_TRACE_PARENT`, `HEADER_IDEMPOTENCY_KEY`, etc.) and `TraceContext` / `SchemaDescriptor` |
| `crates/eventbus-core/src/contract/delivery.rs` | `DeliveryInspector`, `DeliveryOutcome`, `DeliveryState` — delivery inspection hooks |
| `crates/eventbus-outbox/src/consumer/` | `ConsumerMessageRecord` — record type for consumer-side tracking |
| `crates/eventbus-core/src/serde_bytes.rs` | Custom serde module for `Vec<u8>` — serializes payload as base64 string |

## Key Constraints

- `ExactlyOnce` delivery guarantee requires `PublishConfirmation::Persisted` — enforced by `PublishOptions::validate()` and `GuaranteeMatrix::validate()`.
- `BackpressurePolicy` requires `max_pending_acks >= max_in_flight > 0`.
- `SubscriptionConfig` fields `max_in_flight` / `max_pending_acks` must agree with `backpressure` when both are set.
- Async application traits use `BoxFuture` for dynamic dispatch. `StreamBackend` uses `impl Future + Send` and static dispatch.
