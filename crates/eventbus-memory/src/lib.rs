//! In-process stream backend for testing [`eventbus-contract`](https://docs.rs/eventbus-contract)
//! without external services.
//!
//! The default `test-utils` feature enables the backend and its dependencies.
//! Disabling it leaves this crate with no public items.

#[cfg(feature = "test-utils")]
/// A [`StreamBackend`](eventbus_core::stream::StreamBackend) implementation
/// for use with [`StreamBus`](eventbus_core::stream::StreamBus).
pub mod memory;
#[cfg(feature = "test-utils")]
pub use memory::MemoryStreamBackend;
