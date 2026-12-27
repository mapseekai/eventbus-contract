# eventbus-contract

[![Crates.io](https://img.shields.io/crates/v/eventbus-contract.svg)](https://crates.io/crates/eventbus-contract)
[![Docs.rs](https://docs.rs/eventbus-contract/badge.svg)](https://docs.rs/eventbus-contract)

Object-safe event-bus contract for Rust, with a Redis Streams backend, an in-process backend for tests, plus optional outbox + DDD integration-event helpers — all behind feature flags.

This is the **facade crate**. It re-exports the contract traits from [`eventbus-core`](https://crates.io/crates/eventbus-core) plus the chosen backends and helpers.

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
    )
    .ack_mode(AckMode::AutoOnHandlerSuccess)
    .max_in_flight(8)
    .build()?;

    let sub = bus.subscribe_with(cfg, Echo).await?;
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

## Features

| Feature | Default | What it pulls in |
|---|---|---|
| `memory` | yes | `eventbus-memory` (in-process backend) |
| `redis` | no | `eventbus-redis` (Redis Streams) |
| `redis-watermill` | no | `eventbus-redis/watermill` for Go Watermill Redis Stream entries |
| `tracing` | no | `tracing` instrumentation on hot paths |

`outbox` and `integration` features are reserved for 0.3.0 — those trait
crates live in the workspace today but are not yet published to crates.io
because there is no reference implementation. They will return as features
alongside a concrete impl crate (e.g. `eventbus-postgres-outbox`).

## Workspace

| Crate | Purpose | Published in 0.2.x |
|---|---|:---:|
| [`eventbus-core`](https://crates.io/crates/eventbus-core) | Contract traits + value types + generic `StreamBus` | ✅ |
| [`eventbus-memory`](https://crates.io/crates/eventbus-memory) | In-process `StreamBackend` | ✅ |
| [`eventbus-redis`](https://crates.io/crates/eventbus-redis) | Redis Streams `StreamBackend` + JSON/Watermill stream codecs | ✅ |
| `eventbus-outbox` | Outbox + dispatcher traits | 🛑 0.3.0 (awaiting reference impl) |
| `eventbus-integration` | DDD integration-event surface | 🛑 0.3.0 (awaiting reference impl) |
| `eventbus-contract` (this crate) | Facade re-exporting the published crates | ✅ |

## Migrating from 0.1

See [MIGRATION-0.2.md](https://github.com/zwishing/eventbus-contract/blob/main/MIGRATION-0.2.md). 0.2.0 is a breaking refactor: object-safe trait surface, `Delivery + DeliveryControl` split with consume-self ack, newtype IDs, `SubscriptionConfig` builder, `BatchOutcome` per-message results, and the workspace split.

## License

MIT
