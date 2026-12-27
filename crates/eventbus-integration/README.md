# eventbus-integration

Thin DDD integration-event surface atop [eventbus-core](https://crates.io/crates/eventbus-core).

This crate is **workspace-only in 0.3.x**: it is not published to crates.io or exposed through a facade feature. Applications provide the implementations of these traits.

Provides three trait abstractions for translating domain integration events into bus messages:

| Trait | Purpose |
|---|---|
| `IntegrationEvent` | Domain event → topic / key / kind metadata |
| `MessageFactory` | Build a `Message` from an `IntegrationEvent` |
| `EventPublisher` | Publish one or many integration events |

## Use from a local checkout

Add a path dependency to the crate directory. Adjust the path relative to the consuming package's `Cargo.toml`:

```toml
[dependencies]
eventbus-integration = { path = "../eventbus-contract/crates/eventbus-integration" }
```

```rust
use eventbus_integration::{IntegrationEvent, MessageFactory, EventPublisher};
```

## Implementing an event

```rust,ignore
use eventbus_integration::IntegrationEvent;

pub struct OrderCreated { pub order_uid: String }

impl IntegrationEvent for OrderCreated {
    fn event_topic(&self) -> &str { "orders.created.v1" }
    fn event_key(&self) -> &str { &self.order_uid }
    fn event_kind(&self) -> &str { "OrderCreated" }
}
```

Plug a domain-specific `MessageFactory` (which captures source, schema, headers) and publish through any `Publisher` impl from `eventbus-core` or its backends.

## License

MIT
