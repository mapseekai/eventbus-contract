# eventbus-contract

Object-safe event-bus contract for Rust, with a Redis Streams backend and an
in-process backend for tests.

Minimum supported Rust version: **1.86** (checked in CI with all features and targets).

## Documentation

The project guide is published at
[mapseekai.github.io/eventbus-contract](https://mapseekai.github.io/eventbus-contract/).
Use it for installation, backend guides, delivery semantics, configuration
constraints, and contributor documentation. Exact API signatures remain on
[docs.rs](https://docs.rs/eventbus-contract/0.2.4/eventbus_contract/).

## Workspace layout

| Crate | What it provides | Published in 0.2.x |
|---|---|:---:|
| `eventbus-core` | Object-safe traits (`Publisher`, `Subscriber`, `Handler`, `Delivery`, `DeliveryControl`), value types, generic `StreamBus`. | ✅ |
| `eventbus-memory` | In-process `StreamBackend` behind the default-on `test-utils` feature. | ✅ |
| `eventbus-redis` | Production `RedisBackend` over `XADD` / `XREADGROUP` / `XACK` / `XAUTOCLAIM`, with optional Watermill Redis Stream codecs. | ✅ |
| `eventbus-outbox` | Transactional outbox + dispatcher + dead-letter + idempotency traits. | 🛑 0.3.0 (awaiting reference impl) |
| `eventbus-integration` | DDD integration-event helpers (`IntegrationEvent`, `MessageFactory`, `EventPublisher`). | 🛑 0.3.0 (awaiting reference impl) |
| `eventbus-contract` | Facade — re-exports the published crates behind feature flags. | ✅ |

## Features (facade)

- `memory` (default) — in-process backend for tests / dev.
- `redis` — Redis Streams backend.
- `redis-watermill` - Redis Streams backend plus Watermill canonical entry decoding.
- `tracing` — `tracing` instrumentation on hot paths.

`outbox` and `integration` features are reserved for 0.3.0. The trait crates
live in this workspace today but are not yet published to crates.io because
they have no reference implementation. Once a concrete impl ships
(e.g. `eventbus-postgres-outbox`), the trait crates and their facade
features will land together.

## Quickstart

This example uses the default `memory` feature. Add Tokio directly to your
application for the `#[tokio::main]` macro and its multithreaded runtime.

```toml
[dependencies]
eventbus-contract = "0.2.4"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust
use std::sync::Arc;

use eventbus_contract::core::stream::{StreamBus, StreamBusOptions};
use eventbus_contract::memory::MemoryStreamBackend;
use eventbus_contract::prelude::*;

#[tokio::main]
async fn main() -> Result<(), EventBusError> {
    let backend = Arc::new(MemoryStreamBackend::default());
    let bus = StreamBus::new(backend, StreamBusOptions::default())?;

    struct Echo;
    impl Handler for Echo {
        fn handle(&self, d: Box<dyn DeliveryHandle>)
            -> BoxFuture<'_, Result<(), EventBusError>>
        {
            Box::pin(async move { d.ack().await })
        }
    }

    let cfg = SubscriptionConfig::builder(
        Topic::new("orders")?,
        ConsumerGroup::new("svc-a")?,
    ).max_in_flight(8).build()?;

    let sub = bus.subscribe(cfg, Echo).await?;
    sub.close().await?;
    Ok(())
}
```

The example opens and closes a subscription. For Redis Streams, enable the
`redis` feature on `eventbus-contract`. Choose `redis-watermill` to read Go
Watermill entries and register the matching codec on the stream.

```toml
# Replace the facade dependency above for Watermill support.
eventbus-contract = { version = "0.2.4", features = ["redis-watermill"] }
```

## Migrating from `eventbus-contract` 0.1

See [`MIGRATION-0.2.md`](./MIGRATION-0.2.md). Highlights: crate rename,
`Handler` takes `Box<dyn DeliveryHandle>`, `Delivery`/`DeliveryControl` split,
`ack`/`nack`/`retry` consume `Box<Self>`, newtype IDs, builder-driven
`SubscriptionConfig`, `BatchOutcome` from `publish_batch`.

## Changelog

See [`CHANGELOG.md`](./CHANGELOG.md).

## License

MIT.
