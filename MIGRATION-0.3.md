# Migrating from 0.2.x to 0.3.0

Upgrade all direct EventBus dependencies together. Cargo's 0.2 requirement
excludes 0.3. Use `eventbus-contract = "0.3.0"` and keep the features you need.
If you depend on core, memory or Redis directly, update those requirements too.
Rust 1.86 remains the minimum. Outbox and integration remain workspace-only.

## Choose a delivery policy before deploying

0.2 accepted AtMostOnce subscriptions with manual or success-based ACKs and
could reclaim pending entries or republish retries. In 0.3 the builder returns
`EventBusError::Validation` for any of the following AtMostOnce settings.

- Manual ACK (the default) or AutoOnHandlerSuccess
- A nonzero retry budget
- The source topic as its own dead-letter destination

For loss-tolerant workloads use a dedicated group and pre-acknowledge each entry.

```rust
use eventbus_contract::prelude::*;

fn subscription() -> Result<SubscriptionConfig, EventBusError> {
    SubscriptionConfig::builder(
        Topic::new("telemetry")?,
        ConsumerGroup::new("telemetry-live")?,
    )
    .guarantee(DeliveryGuarantee::AtMostOnce)
    .ack_mode(AckMode::AutoOnReceive)
    .max_retry(0)
    .dead_letter_topic(Topic::new("telemetry.dlq")?)
    .build()
}
```

The handler runs only after a successful individual ACK. Redis must confirm one
pending ID. A failed pre-ACK skips the handler. Await close to check for
the first recorded failure. A crash after
ACK can lose the message. Explicit `retry()` returns a validation error without
publishing or dead-lettering. The subscription never reclaims pending entries.
Duplicate publishes remain distinct entries.

If the business operation must survive failure, choose AtLeastOnce with
AutoOnHandlerSuccess or explicit manual finalization. Make effects idempotent,
set the retry budget and test the dead-letter path. The default guarantee
remains AtLeastOnce.

## Cutover and rollback

1. Inventory all consumers of each group. Stop the old consumers and await
   `close()`. Avoid mixing versions or guarantees within one group.
2. Inspect Redis XPENDING and the group's last delivered ID. Reconcile pending
   work against durable business records before retiring it. Decide whether to
   drain via the old policy or isolate the backlog. Do not blindly acknowledge
   or replay it. For a new group, choose the starting ID deliberately to avoid
   skipping backlog or replaying history.
3. Check that no handler calls retry under AtMostOnce. Smoke-test one delivery,
   a failed pre-ACK and a handler failure. Monitor pending counts and close errors.
4. To roll back, stop the new consumers, check pending records again and restore
   the previous dependency set, lockfile and group configuration together.
   Previously acknowledged entries cannot be restored by a version downgrade.

## Other behavior changes

- With panic unwinding, a handler panic triggers the observer once and the
  subscription continues. Await close to receive the first recorded error.
  A panic alone does not trigger an immediate retry or undo an ACK.
- Redis retries check compatibility with the active reader. Incompatible explicit
  writers fail before XADD. Only a default writer can fall back to the reader's
  encoder. Test all groups sharing a stream. Ordinary publishing and Watermill
  metadata mapping are unchanged.
- Custom StreamBackend implementations inherit defaults for `publish_retry`
  and `ack_before_delivery`. Override the former for asymmetric codecs and
  the latter when ordinary ACK silently accepts missing IDs.
