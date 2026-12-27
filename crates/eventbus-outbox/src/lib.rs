//! Transactional outbox + dispatcher + dead-letter store traits.
//!
//! This crate provides the trait surface for implementing the outbox
//! pattern on top of a database, plus contracts for a dispatcher that drives
//! the relay loop. No implementations are bundled.
//!
//! - [`OutboxStore`] / [`OutboxStatus`] — `Pending → Processing → Sent/Failed/Dead`
//!   state machine for the transactional-outbox pattern.
//! - [`DeadLetterStore`] / [`DeadLetterPolicy`] — exhausted-retry routing.
//! - [`Dispatcher`] / [`Notifier`] / [`Listener`] — outbox-relay worker traits.
//!
//! Workspace-only in 0.3.x: this crate is not published to crates.io or
//! re-exported by the facade. Use a path dependency to its directory in a
//! local checkout and import these traits from `eventbus_outbox`.

pub mod consumer;
pub mod dispatcher;
pub mod idempotency;
pub mod outbox;

pub use consumer::ConsumerMessageRecord;
pub use dispatcher::{Config, Dispatcher, DispatcherConfig, Listener, Notification, Notifier};
pub use idempotency::{IdempotencyClaim, IdempotencyClaimStore, IdempotencyStore};
pub use outbox::dead_letter::{DeadLetterDecision, DeadLetterPolicy, DeadLetterReason};
pub use outbox::{
    AppendRequest, DeadLetterMessageRecord, DeadLetterStore, OutboxMessageRecord, OutboxRecord,
    OutboxStatus, OutboxStore, StateTransitionStore, TransitionInput,
};
