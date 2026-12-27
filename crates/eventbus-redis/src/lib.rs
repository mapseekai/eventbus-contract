//! Redis Streams [`StreamBackend`](eventbus_core::stream::StreamBackend) for
//! the [`eventbus-contract`](https://docs.rs/eventbus-contract) facade.
//!
//! - [`RedisBackend`] - production backend over `XADD` / `XREADGROUP` /
//!   `XACK` / `XAUTOCLAIM`, suitable for at-least-once delivery with consumer
//!   groups.
//! - [`JsonCodec`] - default JSON [`Codec`](eventbus_core::Codec) for envelope
//!   payloads.
//! - [`RedisStreamCodec`] - Redis field-map codec boundary used for
//!   per-stream, per-group, and per-subscription wire-format selection.
//! - `WatermillStreamCodec` - optional `watermill` feature codec for Go
//!   Watermill canonical entries (`_watermill_message_uuid`, `metadata`,
//!   `payload`).
//! - `WatermillMetadataCodec` - opt-in writer that fills missing Watermill
//!   metadata from typed message fields with the `watermill` feature.
//! - `WatermillCorrelationCodec` - also maps Go Watermill correlation IDs
//!   on read and write when registered explicitly.
//! - `WatermillEventTimeCodec` - preserves explicitly declared event times
//!   in addition to correlation IDs.
//! - [`AutoDetectRedisStreamCodec`] - read-only codec that tries registered
//!   stream codecs in order, useful for opt-in mixed-format streams.
//!
//! Enable via `eventbus-contract = { version = "0.3.3", features = ["redis"] }`.
//! Pair with [`StreamBus`](eventbus_core::stream::StreamBus) to obtain a
//! `Publisher + Subscriber`. The `tls` feature wires `redis` over native-TLS.
//! For Watermill compatibility through the facade, enable
//! `eventbus-contract = { version = "0.3.3", features = ["redis-watermill"] }`
//! and register the Watermill read codec on the stream that consumes Go
//! Watermill entries.

pub mod codec;
pub mod redis;

pub use codec::{
    AutoDetectRedisStreamCodec, DecodeContext, EncodeContext, EnvelopeStreamCodec, JsonCodec,
    RedisStreamCodec,
};
#[cfg(feature = "watermill")]
pub use codec::{
    WatermillCorrelationCodec, WatermillEventTimeCodec, WatermillMetadataCodec,
    WatermillStreamCodec,
};
pub use redis::{stream_bus_from_client, stream_bus_from_connection, RedisBackend};
