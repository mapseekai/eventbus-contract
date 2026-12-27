# eventbus-contract

Object-safe event-bus contract for Rust, with a Redis Streams backend and an
in-process backend for tests.

Minimum supported Rust version: **1.86** (checked in CI with all features and targets).

## Documentation

The project guide is published at
[mapseekai.github.io/eventbus-contract](https://mapseekai.github.io/eventbus-contract/).
Use it for installation, backend guides, delivery semantics, configuration
constraints, and contributor documentation. Exact API signatures remain on
[docs.rs](https://docs.rs/eventbus-contract/0.3.3/eventbus_contract/).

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

The outbox and integration crates remain workspace-only in 0.3.3.

## Upgrading from 0.2

`AtMostOnce` requires `AutoOnReceive`, zero retries and a separate dead-letter
topic if configured. Review pending entries before switching consumers.
See the [0.3 migration guide](https://github.com/mapseekai/eventbus-contract/blob/main/MIGRATION-0.3.md).

## Quickstart

This example uses the default `memory` feature. Add Tokio directly to your
application for the `#[tokio::main]` macro and its multithreaded runtime.

```toml
[dependencies]
eventbus-contract = "0.3.3"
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
eventbus-contract = { version = "0.3.3", features = ["redis-watermill"] }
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

### Go Watermill correlation IDs

With `redis-watermill` enabled, use this configuration instead of the one above
to keep the six mappings and also exchange correlation IDs. Register both
directions before subscribing or publishing. Configure dead-letter streams
separately.

```rust
use eventbus_contract::redis::{RedisBackend, WatermillCorrelationCodec};
use eventbus_contract::prelude::Message;
use std::sync::Arc;

fn configure(backend: &RedisBackend) {
    let codec = Arc::new(WatermillCorrelationCodec);
    backend.set_stream_read_codec("orders", codec.clone());
    backend.set_stream_write_codec("orders", codec);
}

fn attach_request(message: &mut Message, request_id: &str) {
    message.correlation_uid = Some(request_id.to_owned());
}
```

Call `attach_request` before publishing a new message. Go can read the ID with
`middleware.MessageCorrelationID(msg)`. For messages from Go, the codec retains
the header and copies its nonempty value to `message.correlation_uid`.
It never generates an ID. A nonempty typed ID that differs from an explicit
`correlation_id` header fails before XADD. Check group and subscription reader
overrides so retries retain both representations.

### Explicit event time and Go CQRS

With `redis-watermill` enabled, use this configuration to keep correlation IDs
and preserve a known business timestamp through retries and dead letters.
Set `msg.occurred_at` from the original event before calling `prepare_order`
on an `orders` message. Never declare a time inferred from Redis as business time.

```rust
use eventbus_contract::prelude::{EventBusError, Message};
use eventbus_contract::redis::{RedisBackend, WatermillEventTimeCodec};
use std::sync::Arc;

fn configure(backend: &RedisBackend) {
    for stream in ["orders", "orders.dlq"] {
        let codec = Arc::new(WatermillEventTimeCodec);
        backend.set_stream_read_codec(stream, codec.clone());
        backend.set_stream_write_codec(stream, codec);
    }
}

fn prepare_order(msg: &mut Message) -> Result<(), EventBusError> {
    // The producer has set msg.occurred_at to the original business time.
    msg.kind = "order.created".into();
    msg.headers.insert("name".into(), "main.OrderCreated".into());
    msg.payload = br#"{"order_id":"order-42"}"#.to_vec().into();
    WatermillEventTimeCodec::declare(msg)
}
```

The project header `eventbus.occurred_at` carries an RFC 3339 timestamp with
up to nine fractional digits. Use `WatermillEventTimeCodec::declared_time`
to distinguish a valid declaration, a missing header and an invalid value.
The latter two cases retain entry-time fallback. A conflicting declaration
fails before XADD.

The Go subscriber must use the same topic, JSON schema and CQRS name.
Here the Go type is `OrderCreated` in package `main`. Set `name` to the exact
result of the Go marshaler's `Name` method. Rust keeps `kind` separate.
See the [Go handler and Redis round trip](https://mapseekai.github.io/eventbus-contract/docs/guides/watermill/).

## Migrating from `eventbus-contract` 0.1

See [`MIGRATION-0.2.md`](./MIGRATION-0.2.md). Highlights: crate rename,
`Handler` takes `Box<dyn DeliveryHandle>`, `Delivery`/`DeliveryControl` split,
`ack`/`nack`/`retry` consume `Box<Self>`, newtype IDs, builder-driven
`SubscriptionConfig`, `BatchOutcome` from `publish_batch`.

## Changelog

See [`CHANGELOG.md`](./CHANGELOG.md).

## License

MIT.
