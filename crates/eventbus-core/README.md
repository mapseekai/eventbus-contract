# eventbus-core

[![Crates.io](https://img.shields.io/crates/v/eventbus-core.svg)](https://crates.io/crates/eventbus-core)
[![Docs.rs](https://docs.rs/eventbus-core/badge.svg)](https://docs.rs/eventbus-core)

Object-safe event-bus contract: traits, value types, and the generic
`StreamBus<B: StreamBackend>`. The contract layer of the
[`eventbus-contract`](https://crates.io/crates/eventbus-contract) facade.

Most users should depend on the facade crate instead — it bundles backends
and helpers behind feature flags. Depend on `eventbus-core` directly only
when you are building a custom `StreamBackend`, a custom `Handler` library,
or otherwise want the trait surface without any backend impl.

## What's here

- **Application interfaces** support dynamic dispatch through `Bus`,
  `Publisher`, `Subscriber`, `Handler`, `Subscription`, `Delivery`,
  `DeliveryControl`, `DeliveryHandle` and `Codec`. Async methods on these
  interfaces return `BoxFuture`. The codec methods are synchronous.
- **Backend implementations** use a concrete `B: StreamBackend`. Its methods
  return `impl Future`, so `dyn StreamBackend` is unavailable.
- **Generic extensions** include `PublisherExt::publish_iter` and
  `SubscriberExt::subscribe_with`. Call these on a publisher or subscriber
  directly. Their generic methods prevent using the extension traits as
  trait objects.
- **Value types**: `Message`, `PublishOptions`, `SubscriptionConfig` (+ builder),
  `BatchOutcome` / `BatchError`, `EventBusError`.
- **Newtype identifiers**: `Topic`, `ConsumerGroup`, `ConsumerName`,
  `MessageId` — `#[repr(transparent)]`, parse-don't-validate.
- **Contract enums**: `DeliveryGuarantee`, `AckMode`, `OrderingMode`,
  `ConsumerBalanceMode`, `OverflowStrategy`, `BackpressurePolicy`.
- **Generic `StreamBus<B>`** + the in-process bus plumbing
  (`stream::{StreamBus, StreamBusOptions, ErrorObserver, ErrorScope}`).

## Object-safe contract

```rust
use std::sync::Arc;
use eventbus_core::{
    BoxFuture, DeliveryHandle, EventBusError, Handler,
};

pub struct MyHandler;

impl Handler for MyHandler {
    fn handle(
        &self,
        delivery: Box<dyn DeliveryHandle>,
    ) -> BoxFuture<'_, Result<(), EventBusError>> {
        Box::pin(async move {
            // delivery.message() / delivery.state()
            delivery.ack().await
        })
    }
}

# fn dyn_dispatch(_: Arc<dyn Handler>) {}
# dyn_dispatch(Arc::new(MyHandler));
```

`DeliveryControl::ack/nack/retry` consume `Box<Self>` — the type system
enforces "finalize at most once" at compile time.

The bus can be shared through `Arc<dyn Bus>` after construction.

```rust
use std::sync::Arc;
use eventbus_core::{Bus, EventBusError, StreamBus, StreamBusOptions};
use eventbus_core::stream::StreamBackend;

pub fn shared_bus<B: StreamBackend>(backend: Arc<B>) -> Result<Arc<dyn Bus>, EventBusError> {
    Ok(Arc::new(StreamBus::new(backend, StreamBusOptions::default())?))
}
```

## Backends live in sibling crates

| Crate | What it provides |
|---|---|
| [`eventbus-memory`](https://crates.io/crates/eventbus-memory) | In-process `StreamBackend` for tests + dev |
| [`eventbus-redis`](https://crates.io/crates/eventbus-redis) | Redis Streams `StreamBackend` + `JsonCodec` |
| [`eventbus-contract`](https://crates.io/crates/eventbus-contract) | Facade re-exporting the published crates behind feature flags |

`eventbus-outbox` (transactional outbox + dispatcher traits) and
`eventbus-integration` (DDD integration-event helpers) live in the
workspace but are not published to crates.io until a reference
implementation lands (planned for 0.3.0).

## Design notes

- Public futures are `Send`. To choose a backend at runtime, construct a
  `StreamBus<B>` with a concrete backend and erase the bus type at the
  application boundary.
- Handler errors don't auto-retry under `AckMode::Manual` — the handler
  owns the finalize decision. `AutoOnHandlerSuccess` is the opt-in
  auto-retry-on-error mode.
- `publish_batch` returns `BatchOutcome` with one `Result<MessageId, _>`
  per input — never fail-fast.
- See [`MIGRATION-0.2.md`](https://github.com/zwishing/eventbus-contract/blob/main/MIGRATION-0.2.md)
  if you're upgrading from `eventbus-contract` 0.1.

## License

MIT

## Subscription failure policy

With panic unwinding enabled, a panic while constructing or polling the handler
future triggers `ErrorScope::HandlerPanic` once. The subscription keeps consuming.
No automatic success ACK or immediate retry follows the panic. An existing ACK
stands, and pending entries remain subject to the group's reclaim policy.
Await `close()` to receive the first recorded delivery error. An unexpected
delivery task exit stops intake and drains outstanding work. Aborting panics
terminate the process.

For `AtMostOnce`, set `AutoOnReceive` and leave `max_retry` at zero. Use a
dedicated consumer group and a distinct dead-letter topic. A failed pre-ACK
skips the handler. Explicit retry is rejected and pending entries are never
reclaimed by this subscription. Custom backends that ignore missing IDs should
override `StreamBackend::ack_before_delivery` to verify the individual ACK.
