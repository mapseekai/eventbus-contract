# eventbus-contract

Object-safe event-bus contract for Rust, with a Redis Streams backend and an
in-process backend for tests.

Minimum supported Rust version: **1.86** (checked in CI with all features and targets).

## Documentation

The project guide is published at
[mapseekai.github.io/eventbus-contract](https://mapseekai.github.io/eventbus-contract/).
Use it for installation, backend guides, delivery semantics, configuration
constraints, and contributor documentation. Exact API signatures remain on
[docs.rs](https://docs.rs/eventbus-contract/0.3.1/eventbus_contract/).

## Workspace layout

| Crate | What it provides | Published in 0.3.x |
|---|---|:---:|
| `eventbus-core` | Object-safe traits (`Publisher`, `Subscriber`, `Handler`, `Delivery`, `DeliveryControl`), value types, generic `StreamBus`. | ✅ |
| `eventbus-memory` | In-process `StreamBackend` behind the default-on `test-utils` feature. | ✅ |
| `eventbus-redis` | Production `RedisBackend` over `XADD` / `XREADGROUP` / `XACK` / `XAUTOCLAIM`, with optional Watermill Redis Stream codecs. | ✅ |
| `eventbus-outbox` | Transactional outbox + dispatcher + dead-letter + idempotency traits. | Workspace only |
| `eventbus-integration` | DDD integration-event helpers (`IntegrationEvent`, `MessageFactory`, `EventPublisher`). | Workspace only |
| `eventbus-contract` | Facade — re-exports the published crates behind feature flags. | ✅ |

## Features (facade)

- `memory` (default) — in-process backend for tests / dev.
- `redis` — Redis Streams backend.
- `redis-watermill` - Redis Streams backend plus Watermill reading and opt-in writing.
- `tracing` — `tracing` instrumentation on hot paths.

The outbox and integration crates remain workspace-only in 0.3.1.

## Upgrading from 0.2

`AtMostOnce` requires `AutoOnReceive`, zero retries and a separate dead-letter
topic if configured. Review pending entries before switching consumers.
See the [0.3 migration guide](https://github.com/mapseekai/eventbus-contract/blob/main/MIGRATION-0.3.md).

## Quickstart

This example uses the default `memory` feature. Add Tokio directly to your
application for the `#[tokio::main]` macro and its multithreaded runtime.

```toml
[dependencies]
eventbus-contract = "0.3.1"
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
eventbus-contract = { version = "0.3.1", features = ["redis-watermill"] }
```

To write routing and schema metadata for Go consumers, configure the stream
before publishing. Enabling the feature alone keeps the JSON writer.

```rust
use eventbus_contract::redis::{RedisBackend, WatermillMetadataCodec};
use std::sync::Arc;

fn configure(backend: &RedisBackend) {
    backend.set_watermill_read_stream("orders");
    backend.set_stream_write_codec("orders", Arc::new(WatermillMetadataCodec));
}
```

For example, a message with kind `order.created` and source `checkout` supplies
`event_type=order.created` and `producer=checkout` when these keys and their
aliases are absent. Equal aliases keep their original names. Conflicting
values fail before XADD. Configure dead-letter streams separately.
See the [Watermill guide](https://mapseekai.github.io/eventbus-contract/docs/guides/watermill/)
for all six mappings and forwarding rules.

## Migrating from `eventbus-contract` 0.1

See [`MIGRATION-0.2.md`](./MIGRATION-0.2.md). Highlights: crate rename,
`Handler` takes `Box<dyn DeliveryHandle>`, `Delivery`/`DeliveryControl` split,
`ack`/`nack`/`retry` consume `Box<Self>`, newtype IDs, builder-driven
`SubscriptionConfig`, `BatchOutcome` from `publish_batch`.

## Changelog

See [`CHANGELOG.md`](./CHANGELOG.md).

## License

MIT.
