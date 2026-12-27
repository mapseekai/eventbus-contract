//! `eventbus-contract` — facade crate that re-exports the contract traits,
//! value types, and backends behind feature flags.
//!
//! Use [`prelude`] for the common imports, then pick a backend via features:
//!
//! - `memory` (default): in-process `MemoryStreamBackend` for
//!   tests, examples, and local development.
//! - `redis`: production `RedisBackend` over Redis Streams /
//!   consumer groups (requires the `redis` server).
//! - `redis-watermill`: extends the Redis backend with Watermill canonical
//!   Redis Stream decoding and opt-in metadata encoding.
//! - `tracing`: enables `tracing` instrumentation on hot paths.
//!
//! In 0.3.x, `eventbus-outbox` and `eventbus-integration` are workspace-only
//! trait crates. Use path dependencies for them in a local checkout.
//!
//! [Upgrading from 0.2](https://github.com/mapseekai/eventbus-contract/blob/main/MIGRATION-0.3.md)
//!
//! AtMostOnce subscriptions require AutoOnReceive and zero retries.
//! Use a dedicated group and a separate dead-letter topic if configured.
//!
//! Recommended setup:
//!
//! ```toml
//! [dependencies]
//! eventbus-contract = { version = "0.3.3", features = ["redis"] }
//! ```
//!
//! Enable Watermill Redis stream compatibility only when needed:
//!
//! ```toml
//! [dependencies]
//! eventbus-contract = { version = "0.3.3", features = ["redis-watermill"] }
//! ```
//!
//! The JSON writer stays active until you select a writer for the stream.
//! To expose typed routing and schema fields to Go Watermill consumers:
//!
//! ```
//! # #[cfg(feature = "redis-watermill")]
//! # {
//! use eventbus_contract::redis::{RedisBackend, WatermillMetadataCodec};
//! use std::sync::Arc;
//!
//! fn configure(backend: &RedisBackend) {
//!     backend.set_watermill_read_stream("orders");
//!     backend.set_stream_write_codec("orders", Arc::new(WatermillMetadataCodec));
//! }
//! # }
//! ```
//!
//! For Go Watermill correlation IDs, use this configuration instead. Set
//! `correlation_uid` before publishing. The reader keeps the `correlation_id`
//! header and restores its nonempty value to the typed field.
//!
//! ```
//! # #[cfg(feature = "redis-watermill")]
//! # {
//! use eventbus_contract::redis::{RedisBackend, WatermillCorrelationCodec};
//! use eventbus_contract::prelude::Message;
//! use std::sync::Arc;
//!
//! fn configure(backend: &RedisBackend) {
//!     let codec = Arc::new(WatermillCorrelationCodec);
//!     backend.set_stream_read_codec("orders", codec.clone());
//!     backend.set_stream_write_codec("orders", codec);
//! }
//!
//! fn attach_request(message: &mut Message, request_id: &str) {
//!     message.correlation_uid = Some(request_id.to_owned());
//! }
//! # }
//! ```
//!
//! To preserve an explicitly declared business time and address a Go CQRS
//! handler, use the following configuration instead. Match the subscriber's
//! topic, marshaler name and payload schema. Existing codecs remain unchanged.
//!
//! ```
//! # #[cfg(feature = "redis-watermill")]
//! # {
//! use eventbus_contract::prelude::{EventBusError, Message};
//! use eventbus_contract::redis::{RedisBackend, WatermillEventTimeCodec};
//! use std::sync::Arc;
//!
//! fn configure(backend: &RedisBackend) {
//!     for stream in ["orders", "orders.dlq"] {
//!         let codec = Arc::new(WatermillEventTimeCodec);
//!         backend.set_stream_read_codec(stream, codec.clone());
//!         backend.set_stream_write_codec(stream, codec);
//!     }
//! }
//!
//! fn prepare_order(msg: &mut Message) -> Result<(), EventBusError> {
//!     // The producer has set msg.occurred_at to the original business time.
//!     msg.kind = "order.created".into();
//!     msg.headers.insert("name".into(), "main.OrderCreated".into());
//!     msg.payload = br#"{"order_id":"order-42"}"#.to_vec().into();
//!     WatermillEventTimeCodec::declare(msg)
//! }
//! # }
//! ```
//!
//! See [`MIGRATION-0.2.md`](https://github.com/zwishing/eventbus-contract/blob/main/MIGRATION-0.2.md)
//! for upgrading from `eventbus-contract` 0.1.

pub use eventbus_core as core;

#[cfg(feature = "memory")]
pub use eventbus_memory as memory;

#[cfg(feature = "redis")]
pub use eventbus_redis as redis;

pub mod prelude {
    //! Common imports for users of the event bus.
    pub use eventbus_core::{
        AckMode, BackpressurePolicy, BatchError, BatchOutcome, BoxFuture, BoxedError, Bus, Codec,
        ConsumerBalanceMode, ConsumerGroup, ConsumerName, Delivery, DeliveryControl,
        DeliveryGuarantee, DeliveryHandle, DeliveryState, EventBusError, Handler, Message,
        MessageId, OrderingMode, OverflowStrategy, PublishConfirmation, PublishOptions, Publisher,
        PublisherExt, Subscriber, SubscriberExt, Subscription, SubscriptionConfig,
        SubscriptionConfigBuilder, Topic,
    };
}
