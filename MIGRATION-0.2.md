# Migrating from `eventbus-contract` 0.1 to `eventbus-contract` 0.2

For the next upgrade, see [Migrating to 0.3](./MIGRATION-0.3.md).

## Runtime and async-contract fixes (unreleased)

- Existing Redis connection constructors remain source compatible and now poll
  without blocking their shared socket. Prefer
  `stream_bus_from_client(client, options).await` or
  `RedisBackend::from_client(client).await` for dedicated blocking readers.
- Subscription-specific Redis codecs are released on close, abort or consumer-task
  exit along with reader connections and reclaim cursors. Re-register the codec when restarting a
  consumer with the same name. Stream/group overrides are unaffected.
- `retry_backoff` now delays retry publication. The original entry remains pending
  and retains its in-flight permit until the retry is published and ACKed. Graceful
  `close()` waits for this delay just as it waits for an in-flight handler.
- Subscriptions with retries reject `retry_backoff >= claim_idle_timeout`. This is
  a minimum check: configure every competing consumer's idle timeout to exceed the
  entire handler + backoff + retry publication/ACK duration. Slow work can otherwise
  be reclaimed while still executing; the bus does not renew pending-entry leases.
- Reclaim scans only take messages for reserved handler slots. Read timeouts are
  capped by the next scan deadline; scans pause while the subscription is full.
- Outbox, dispatcher, idempotency and integration traits now promise `Send`
  futures, matching `StreamBackend`. Existing `async fn` implementations work if
  their futures are `Send`. Implementations retaining `Rc` or non-Send guards
  across an await must release them first or use Send state. Generic workers can
  now await these traits from `tokio::spawn` and from Core's `BoxFuture` handlers.

## Workspace split

The `eventbus-contract` crate is now a thin facade re-exporting from a
workspace of contract + backend + helper crates. The crate name is
unchanged; the version bump is `0.1 → 0.2` (breaking).

```toml
# Before (0.1)
[dependencies]
eventbus-contract = "0.1"

# After (0.2) — facade crate
[dependencies]
eventbus-contract = { version = "0.2", features = ["redis"] }
```

```rust
// Before
use eventbus_contract::{Bus, Publisher, /* ... */};

// After
use eventbus_contract::prelude::*;
```

The single `eventbus-contract` crate is now a workspace:

| Crate | Purpose |
|---|---|
| `eventbus-core` | Object-safe traits + value types + the `StreamBus` |
| `eventbus-memory` | In-process backend, default-on under the facade |
| `eventbus-redis` | Redis Streams backend |
| `eventbus-outbox` | Transactional outbox + dispatcher helpers (workspace-only in 0.2.0 and 0.3.0) |
| `eventbus-integration` | DDD integration-event surface (workspace-only in 0.2.0 and 0.3.0) |
| `eventbus-contract` | Facade — re-exports the above behind feature flags |

## Handler signature

```rust
// Before — generic, &dyn Delivery
impl Handler for MyHandler {
    fn handle<D: Delivery + Send + Sync>(&self, d: &D) -> impl Future<Output = Result<(), EventBusError>> { /* ... */ }
}

// After — receives Box<dyn DeliveryHandle>, returns BoxFuture
impl Handler for MyHandler {
    fn handle(&self, d: Box<dyn DeliveryHandle>)
        -> BoxFuture<'_, Result<(), EventBusError>>
    {
        Box::pin(async move {
            // d.message(), d.state(), d.ack().await?, d.nack(reason).await?, ...
            Ok(())
        })
    }
}
```

## ack / nack / retry consume `Box<Self>`

```rust
// Before — could (incorrectly) call ack twice; runtime AtomicBool guard.
delivery.ack().await?;
// delivery.nack(reason).await?; // 0.1 silently ignored

// After — Box<Self> consumed; second call won't compile.
delivery.ack().await?;
// delivery.nack(reason).await?; // E0382: use of moved value
```

Each handle permits at most one explicit action. If you drop it without
calling `ack`, `nack` or `retry`, the subscription's `AckMode` determines the outcome.

| Mode | Effect of dropping the handle |
| --- | --- |
| `Manual` (default) | The message stays pending and may be reclaimed after the idle timeout. The handler's return value does not trigger an ACK. |
| `AutoOnReceive` | The bus has already acknowledged the message before invoking the handler. A handler failure cannot undo this ACK. |
| `AutoOnHandlerSuccess` | When the handler returns, the bus attempts an ACK on `Ok` or a retry on `Err`, unless the handler already took an explicit action. |

An attempted ACK or retry can fail. For example, an exhausted retry budget
without a dead-letter topic can leave a message pending. Check the result of
`close()` for delivery and ACK worker errors.

## `nack` / `retry` reason: `BoxedError`, not `&dyn Error`

```rust
// Before
delivery.nack(&my_error).await?;

// After
delivery.nack(Box::new(my_error)).await?;

// Or, with the BoxedError alias:
let reason: BoxedError = Box::new(EventBusError::Internal("explanation".into()));
delivery.retry(reason).await?;
```

## `Topic` / `ConsumerGroup` / `ConsumerName` / `MessageId` — newtypes

```rust
// Before — stringly-typed config
let cfg = SubscriptionConfig {
    topic: "orders".to_string(),
    consumer_group: "svc-a".to_string(),
    consumer_name: "node-1".to_string(),
    ..Default::default()
};

// After — parse-don't-validate at construction, builder for the rest
let cfg = SubscriptionConfig::builder(
    Topic::new("orders")?,
    ConsumerGroup::new("svc-a")?,
)
.consumer_name(ConsumerName::new("node-1")?)
.max_in_flight(8)
.build()?;
```

All four newtypes are `#[repr(transparent)]` over `String`.
For `Topic`, `ConsumerGroup` and `ConsumerName`, `str::parse` uses the same
validation as `TryFrom<&str>`. Existing `try_from` calls continue to work.

## `publish_batch` returns `BatchOutcome`

```rust
// Before — fail-fast on first error.
bus.publish_batch(msgs.into_iter(), opts).await?;

// After — every input gets a slot.
let outcome = bus.publish_batch(msgs, opts).await?;
if !outcome.all_ok() {
    for (idx, result) in outcome.results.iter().enumerate() {
        if let Err(err) = result {
            tracing::warn!(idx, %err, "publish failed");
        }
    }
}
```

`BatchOutcome` is marked `#[must_use]`. With `deny(unused_must_use)`,
discarding the value after `.await?` fails to compile. Inspect the slots or
call `into_result()` to treat any failed publish as a batch failure.

Iterator-friendly form via the monomorphic extension trait:

```rust
use eventbus_contract::prelude::*;
use eventbus_core::PublisherExt;
let outcome = bus.publish_iter(msgs_iter, opts).await?;
```

## Memory backend feature gate

```toml
# Default-on under the eventbus facade
eventbus-contract = { version = "0.2" }

# To exclude the in-process backend (typical production)
eventbus-contract = { version = "0.2", default-features = false, features = ["redis"] }
```

## Subscription lifecycle

`Subscription::close` consumes `Arc<Self>` (object-safe). Concrete `StreamSubscription`
also exposes a `&self` form and a new `abort()`:

```rust
// dyn Subscription
Arc::clone(&sub).close().await?;

// Concrete StreamSubscription
sub.close().await?;          // graceful drain
sub.abort().await?;          // immediate abort, no drain
```

## Error chain

`EventBusError::source(context, inner)` is the canonical way to wrap a
caused-by error. Library code (and any custom backends) should prefer this
over `EventBusError::Internal(format!("...: {err}"))` so consumers can walk
`std::error::Error::source()`.

Batched ACKs now report the backend error category to each waiter. Code
matching only `Connection` should also handle e.g. `Timeout` and `Source`.
For a shared cause, follow the error chain to the original backend error.
If the ACK worker panics, graceful shutdown reports that failure unless an
earlier delivery error takes precedence.

## Observability

```rust
// New scopes
ErrorScope::Drop          // subscription dropped without close
ErrorScope::HandlerPanic  // delivery task panicked
ErrorScope::Publish       // batch publish task panicked or was cancelled
ErrorScope::AckFlush      // ACK batch failed or the worker panicked

// Panics use on_panic. A cancelled publish task uses on_error.
trait ErrorObserver {
    fn on_panic(&self, scope: ErrorScope, payload: &str) {}
}
```

```toml
# Tracing instrumentation
eventbus-contract = { version = "0.2", features = ["tracing"] }
```
