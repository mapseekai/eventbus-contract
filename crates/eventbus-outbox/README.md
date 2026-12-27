# eventbus-outbox

Transactional outbox + dispatcher + dead-letter + idempotency trait surface for the [eventbus-contract](https://crates.io/crates/eventbus-contract) workspace.

This crate is **workspace-only in 0.2.x**: it is not published to crates.io or exposed through a facade feature. It provides contracts for database-backed outboxes and relay workers. The traits depend only on `eventbus-core` types; no implementations are bundled.

## What's in the crate

| Trait | Purpose |
|---|---|
| `OutboxStore` | Append + lock + mark-sent / failed / dead for the `Pending → Processing → Sent / Failed / Dead` state machine |
| `StateTransitionStore` | Validated state transitions with audit-friendly metadata |
| `DeadLetterStore` | Append exhausted-retry messages |
| `IdempotencyStore` / `IdempotencyClaimStore` | Cross-cutting dedup + lease-based claim |
| `Dispatcher` / `Notifier` / `Listener` | Outbox-relay worker traits |

Records: `AppendRequest`, `OutboxMessageRecord`, `DeadLetterMessageRecord`, `ConsumerMessageRecord`, `IdempotencyClaim`, `TransitionInput`. Helper types: `OutboxStatus`, `DeadLetterDecision`, `DeadLetterPolicy`, `DeadLetterReason`.

## Use from a local checkout

Add a path dependency to the crate directory. Adjust the path relative to the consuming package's `Cargo.toml`:

```toml
[dependencies]
eventbus-core = { path = "../eventbus-contract/crates/eventbus-core" }
eventbus-outbox = { path = "../eventbus-contract/crates/eventbus-outbox" }
```

```rust
use eventbus_outbox::{OutboxStore, OutboxStatus, AppendRequest};
```

## Implementing a backend

```rust,ignore
use eventbus_outbox::{OutboxStore, AppendRequest, OutboxMessageRecord};
use eventbus_core::EventBusError;

struct PostgresOutbox { /* ... */ }

impl OutboxStore for PostgresOutbox {
    async fn append(&self, req: AppendRequest) -> Result<(), EventBusError> { /* ... */ }
    async fn append_batch(&self, reqs: Vec<AppendRequest>) -> Result<(), EventBusError> { /* ... */ }
    async fn lock_pending(&self, /* ... */) -> Result<Vec<OutboxMessageRecord>, EventBusError> { /* ... */ }
    /* ... */
}
```

Payloads are `bytes::Bytes` (aligned with `Message::payload`).

## License

MIT
