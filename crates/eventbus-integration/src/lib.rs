//! DDD integration-event contracts built on [`eventbus_core`].
//!
//! - [`IntegrationEvent`] — domain-event trait that contributes the kind,
//!   topic, and business key.
//! - [`MessageFactory`] — builds an [`eventbus_core::Message`] envelope from
//!   an `IntegrationEvent`.
//! - [`EventPublisher`] — publishing interface that accepts integration
//!   events directly.
//!
//! Applications provide the implementations of these traits.
//!
//! Workspace-only in 0.3.x: this crate is not published to crates.io or
//! re-exported by the facade. Use a path dependency to its directory in a
//! local checkout and import these traits from `eventbus_integration`.

pub mod integration;

pub use integration::{EventPublisher, IntegrationEvent, MessageFactory};
