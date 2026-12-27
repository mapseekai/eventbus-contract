# eventbus-contract

[![Crates.io](https://img.shields.io/crates/v/eventbus-contract.svg)](https://crates.io/crates/eventbus-contract)
[![Docs.rs](https://docs.rs/eventbus-contract/badge.svg)](https://docs.rs/eventbus-contract)

This facade re-exports the object-safe Rust event bus traits from [`eventbus-core`](https://crates.io/crates/eventbus-core). It includes an in-process backend by default. Enable `redis` for Redis Streams.

The outbox and integration-event traits are available as workspace path dependencies in 0.3.x.

## Upgrading from 0.2

`AtMostOnce` requires `AutoOnReceive`, zero retries and a separate dead-letter
topic if configured. Review pending entries before switching consumers.
See the [0.3 migration guide](https://github.com/mapseekai/eventbus-contract/blob/main/MIGRATION-0.3.md).

## Quickstart

This example uses the default `memory` feature. Add Tokio directly to your
application for the `#[tokio::main]` macro and its multithreaded runtime.

```toml
[dependencies]
eventbus-contract = "0.3.2"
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
eventbus-contract = { version = "0.3.2", features = ["redis-watermill"] }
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

## Features

| Feature | Default | What it pulls in |
|---|---|---|
| `memory` | yes | `eventbus-memory` (in-process backend) |
| `redis` | no | `eventbus-redis` (Redis Streams) |
| `redis-watermill` | no | `eventbus-redis/watermill` for Go Watermill Redis Stream entries |
| `tracing` | no | `tracing` instrumentation on hot paths |

The outbox and integration crates remain workspace-only in 0.3.2.

## Workspace

| Crate | Purpose | Published in 0.3.x |
|---|---|:---:|
| [`eventbus-core`](https://crates.io/crates/eventbus-core) | Contract traits + value types + generic `StreamBus` | ✅ |
| [`eventbus-memory`](https://crates.io/crates/eventbus-memory) | In-process `StreamBackend` | ✅ |
| [`eventbus-redis`](https://crates.io/crates/eventbus-redis) | Redis Streams `StreamBackend` + JSON/Watermill stream codecs | ✅ |
| `eventbus-outbox` | Outbox + dispatcher traits | Workspace only |
| `eventbus-integration` | DDD integration-event surface | Workspace only |
| `eventbus-contract` (this crate) | Facade re-exporting the published crates | ✅ |

## Migrating from 0.1

See [MIGRATION-0.2.md](https://github.com/zwishing/eventbus-contract/blob/main/MIGRATION-0.2.md). 0.2.0 is a breaking refactor: object-safe trait surface, `Delivery + DeliveryControl` split with consume-self ack, newtype IDs, `SubscriptionConfig` builder, `BatchOutcome` per-message results, and the workspace split.

## License

MIT
