//! Built-in [`Codec`] implementations for the
//! `eventbus-redis` crate.
//!
//! Currently:
//! - [`JsonCodec`]: wire-compatible with the Go `StreamBus`. Encodes a
//!   `{"message": {...}}` envelope (matching `redisStreamPayload` in Go).
//! - [`EnvelopeStreamCodec`]: Redis field-map wrapper that stores the output
//!   of any core byte-level [`Codec`] in a single `message` field.
//! - [`AutoDetectRedisStreamCodec`]: read-only field-map codec that tries
//!   configured Redis stream codecs in order.
//! - `WatermillStreamCodec`: optional `watermill` feature codec for Go
//!   Watermill canonical Redis Stream entries.

use std::collections::HashMap;
use std::sync::Arc;

use eventbus_core::{Codec, EventBusError, Message};
#[cfg(feature = "watermill")]
use eventbus_core::{HEADER_CONTENT_TYPE, HEADER_EVENT_VERSION, HEADER_IDEMPOTENCY_KEY};

#[cfg(feature = "watermill")]
mod event_time;
#[cfg(feature = "watermill")]
pub use event_time::WatermillEventTimeCodec;
pub use json::JsonCodec;

pub type RedisStreamFields = HashMap<String, Vec<u8>>;

/// Redis Stream field that holds the encoded envelope in the default format.
pub(crate) const REDIS_FIELD_MESSAGE: &str = "message";

/// Reserved Watermill entry field carrying the message UUID.
#[cfg(feature = "watermill")]
const WATERMILL_UUID_FIELD: &str = "_watermill_message_uuid";

#[derive(Debug, Clone, Copy)]
pub struct EncodeContext<'a> {
    pub stream: &'a str,
}

#[derive(Debug, Clone, Copy)]
pub struct DecodeContext<'a> {
    pub stream: &'a str,
    pub redis_id: &'a str,
}

pub trait RedisStreamCodec: Send + Sync {
    /// Returns the underlying wire codec name for compatibility and observability.
    fn name(&self) -> &str;

    fn encode_fields(
        &self,
        ctx: EncodeContext<'_>,
        msg: &Message,
    ) -> Result<Vec<(String, Vec<u8>)>, EventBusError>;

    fn decode_fields(
        &self,
        ctx: DecodeContext<'_>,
        fields: &RedisStreamFields,
    ) -> Result<Message, EventBusError>;

    fn can_decode(&self, fields: &RedisStreamFields) -> bool;

    /// Additional invariants when probing retry data across different codecs.
    /// The registry already checks identity, payload and retry headers.
    fn retry_metadata_matches(&self, _original: &Message, _decoded: &Message) -> bool {
        true
    }
}

/// Redis stream wrapper that stores the output of any core byte-level
/// [`Codec`] in a single `message` field, and preserves the
/// wrapped wire codec identity in [`Self::name`].
///
/// With the default [`JsonCodec`] inner codec this matches the Go
/// `StreamBus` wire format.
#[derive(Clone)]
pub struct EnvelopeStreamCodec {
    inner: Arc<dyn Codec>,
}

impl Default for EnvelopeStreamCodec {
    fn default() -> Self {
        Self::from_core_codec(Arc::new(JsonCodec))
    }
}

impl EnvelopeStreamCodec {
    pub fn from_core_codec(inner: Arc<dyn Codec>) -> Self {
        Self { inner }
    }
}

impl std::fmt::Debug for EnvelopeStreamCodec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EnvelopeStreamCodec")
            .field("inner", &self.inner.name())
            .finish()
    }
}

impl RedisStreamCodec for EnvelopeStreamCodec {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn encode_fields(
        &self,
        _ctx: EncodeContext<'_>,
        msg: &Message,
    ) -> Result<Vec<(String, Vec<u8>)>, EventBusError> {
        Ok(vec![(
            REDIS_FIELD_MESSAGE.to_string(),
            self.inner.encode(msg)?,
        )])
    }

    fn decode_fields(
        &self,
        _ctx: DecodeContext<'_>,
        fields: &RedisStreamFields,
    ) -> Result<Message, EventBusError> {
        let bytes = fields.get(REDIS_FIELD_MESSAGE).ok_or_else(|| {
            EventBusError::Serialization(format!(
                "envelope entry missing '{REDIS_FIELD_MESSAGE}' field"
            ))
        })?;
        self.inner.decode(bytes)
    }

    fn can_decode(&self, fields: &RedisStreamFields) -> bool {
        fields.contains_key(REDIS_FIELD_MESSAGE)
    }
}

#[derive(Clone)]
pub struct AutoDetectRedisStreamCodec {
    codecs: Vec<Arc<dyn RedisStreamCodec>>,
}

impl AutoDetectRedisStreamCodec {
    pub fn new(codecs: Vec<Arc<dyn RedisStreamCodec>>) -> Self {
        Self { codecs }
    }

    /// Auto-detect between the default envelope format and Watermill
    /// canonical entries, preferring the envelope format.
    #[cfg(feature = "watermill")]
    pub fn with_watermill() -> Self {
        Self::new(vec![
            Arc::new(EnvelopeStreamCodec::default()),
            Arc::new(WatermillStreamCodec),
        ])
    }
}

/// Detects only the default envelope format. Feature flags never change this
/// set — use [`AutoDetectRedisStreamCodec::with_watermill`] (or
/// [`AutoDetectRedisStreamCodec::new`]) to opt in to more formats.
impl Default for AutoDetectRedisStreamCodec {
    fn default() -> Self {
        Self::new(vec![Arc::new(EnvelopeStreamCodec::default())])
    }
}

impl std::fmt::Debug for AutoDetectRedisStreamCodec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<&str> = self.codecs.iter().map(|codec| codec.name()).collect();
        f.debug_struct("AutoDetectRedisStreamCodec")
            .field("codecs", &names)
            .finish()
    }
}

impl RedisStreamCodec for AutoDetectRedisStreamCodec {
    fn name(&self) -> &str {
        "auto-detect"
    }

    fn encode_fields(
        &self,
        _ctx: EncodeContext<'_>,
        _msg: &Message,
    ) -> Result<Vec<(String, Vec<u8>)>, EventBusError> {
        Err(EventBusError::Validation(
            "auto-detect Redis stream codec cannot be used for writes".into(),
        ))
    }

    fn decode_fields(
        &self,
        ctx: DecodeContext<'_>,
        fields: &RedisStreamFields,
    ) -> Result<Message, EventBusError> {
        let mut decode_errors = Vec::new();
        for codec in &self.codecs {
            if codec.can_decode(fields) {
                match codec.decode_fields(ctx, fields) {
                    Ok(message) => return Ok(message),
                    Err(error) => {
                        decode_errors.push(format!("{}: {error}", codec.name()));
                    }
                }
            }
        }

        if !decode_errors.is_empty() {
            return Err(EventBusError::Serialization(format!(
                "no RedisStreamCodec could decode matching entry fields: {}",
                decode_errors.join("; ")
            )));
        }

        let mut names: Vec<&str> = fields.keys().map(String::as_str).collect();
        names.sort_unstable();
        Err(EventBusError::Serialization(format!(
            "no RedisStreamCodec could decode entry fields: [{}]",
            names.join(", ")
        )))
    }

    fn can_decode(&self, fields: &RedisStreamFields) -> bool {
        self.codecs.iter().any(|codec| codec.can_decode(fields))
    }
}

/// Codec for Go Watermill canonical Redis Stream entries
/// (`_watermill_message_uuid` / `metadata` / `payload`).
///
/// `kind`, `source`, `content_type`, and `event_version` are derived from
/// producer-supplied metadata keys (`event_type`, `producer`, ...). Treat
/// them as untrusted input: anything a Watermill producer writes flows into
/// these fields, so validate them before making routing or trust decisions.
///
/// `occurred_at` is derived from the Redis entry ID's millisecond timestamp
/// (stable across redeliveries), falling back to the decode time when the ID
/// has no parseable timestamp.
#[cfg(feature = "watermill")]
#[derive(Debug, Default, Clone, Copy)]
pub struct WatermillStreamCodec;

#[cfg(feature = "watermill")]
impl RedisStreamCodec for WatermillStreamCodec {
    fn name(&self) -> &str {
        "watermill"
    }

    fn encode_fields(
        &self,
        _ctx: EncodeContext<'_>,
        msg: &Message,
    ) -> Result<Vec<(String, Vec<u8>)>, EventBusError> {
        encode_watermill(msg, &watermill_metadata(msg))
    }

    fn decode_fields(
        &self,
        ctx: DecodeContext<'_>,
        fields: &RedisStreamFields,
    ) -> Result<Message, EventBusError> {
        let uid = decode_utf8_field(fields, WATERMILL_UUID_FIELD)?;
        let mut headers = decode_watermill_metadata(fields)?;
        let payload = fields.get("payload").cloned().ok_or_else(|| {
            EventBusError::Serialization("watermill entry missing 'payload' field".into())
        })?;
        headers.insert(WATERMILL_UUID_FIELD.to_string(), uid.clone());
        let idempotency_key = headers
            .entry(HEADER_IDEMPOTENCY_KEY.to_string())
            .or_insert_with(|| uid.clone())
            .clone();

        let kind = first_header(&headers, KIND_KEYS).unwrap_or_else(|| DEFAULT_KIND.to_string());
        let source =
            first_header(&headers, SOURCE_KEYS).unwrap_or_else(|| DEFAULT_SOURCE.to_string());
        let content_type = first_header(&headers, CONTENT_KEYS);
        let event_version = first_header(&headers, VERSION_KEYS);
        let key = first_header(&headers, KEY_KEYS).unwrap_or_default();

        Ok(Message {
            uid: uid.clone(),
            topic: eventbus_core::Topic::new(ctx.stream)?,
            key,
            kind,
            source,
            occurred_at: occurred_at_from_redis_id(ctx.redis_id),
            headers,
            payload: bytes::Bytes::from(payload),
            content_type,
            event_version,
            idempotency_key: Some(idempotency_key),
            expires_at: None,
            trace_uid: None,
            correlation_uid: None,
        })
    }

    fn can_decode(&self, fields: &RedisStreamFields) -> bool {
        fields.contains_key(WATERMILL_UUID_FIELD) && fields.contains_key("payload")
    }
}

#[cfg(feature = "watermill")]
fn encode_watermill(
    msg: &Message,
    metadata: &HashMap<String, String>,
) -> Result<Vec<(String, Vec<u8>)>, EventBusError> {
    let metadata = rmp_serde::to_vec_named(metadata)
        .map_err(|err| EventBusError::source("watermill metadata encode", err))?;

    Ok(vec![
        (
            WATERMILL_UUID_FIELD.to_string(),
            msg.uid.as_bytes().to_vec(),
        ),
        ("metadata".to_string(), metadata),
        ("payload".to_string(), msg.payload.to_vec()),
    ])
}

/// Opt-in Watermill writer for routing and schema metadata.
///
/// Uses the same wire format and decoding rules as [`WatermillStreamCodec`].
/// Missing metadata is filled from nonempty typed fields. Conflicting aliases
/// or a disagreement with a nonempty typed field fail before publication.
/// A matching UUID header identifies forwarded entries. In that case, implicit
/// defaults for kind and source stay absent unless supplied as headers.
///
/// ```
/// use eventbus_redis::{RedisBackend, WatermillMetadataCodec};
/// use std::sync::Arc;
///
/// fn configure(backend: &RedisBackend) {
///     backend.set_watermill_read_stream("events");
///     backend.set_stream_write_codec("events", Arc::new(WatermillMetadataCodec));
/// }
/// ```
#[cfg(feature = "watermill")]
#[derive(Debug, Default, Clone, Copy)]
pub struct WatermillMetadataCodec;

#[cfg(feature = "watermill")]
impl RedisStreamCodec for WatermillMetadataCodec {
    fn name(&self) -> &str {
        "watermill-metadata"
    }

    fn encode_fields(
        &self,
        _ctx: EncodeContext<'_>,
        msg: &Message,
    ) -> Result<Vec<(String, Vec<u8>)>, EventBusError> {
        let metadata = enriched_metadata(msg)?;
        encode_watermill(msg, &metadata)
    }

    fn decode_fields(
        &self,
        ctx: DecodeContext<'_>,
        fields: &RedisStreamFields,
    ) -> Result<Message, EventBusError> {
        WatermillStreamCodec.decode_fields(ctx, fields)
    }

    fn can_decode(&self, fields: &RedisStreamFields) -> bool {
        WatermillStreamCodec.can_decode(fields)
    }

    fn retry_metadata_matches(&self, original: &Message, decoded: &Message) -> bool {
        metadata_fields(original)
            .into_iter()
            .zip(metadata_fields(decoded))
            .all(|((names, typed), (_, actual))| {
                let expected = typed.or_else(|| {
                    names
                        .iter()
                        .find_map(|k| original.headers.get(*k).map(String::as_str))
                });
                expected.is_none_or(|value| actual.unwrap_or_default() == value)
            })
    }
}

#[cfg(feature = "watermill")]
fn enriched_metadata(msg: &Message) -> Result<HashMap<String, String>, EventBusError> {
    let mut metadata = msg.headers.clone();
    // The decoder adds this reserved marker even when no routing metadata
    // was supplied. Do not turn its inferred defaults into producer claims.
    let forwarded = metadata.remove(WATERMILL_UUID_FIELD).as_ref() == Some(&msg.uid);
    for (names, typed) in metadata_fields(msg) {
        let mut existing = names.iter().filter_map(|name| metadata.get(*name));
        if let Some(first) = existing.next() {
            if existing.any(|value| value != first) || typed.is_some_and(|v| v != first) {
                return Err(EventBusError::Validation(format!(
                    "conflicting Watermill metadata for {}",
                    names[0]
                )));
            }
        } else if let Some(value) = typed {
            if forwarded
                && matches!(
                    (names[0], value),
                    ("event_type", DEFAULT_KIND) | ("producer", DEFAULT_SOURCE)
                )
            {
                continue;
            }
            metadata.insert(names[0].to_owned(), value.to_owned());
        }
    }
    Ok(metadata)
}

#[cfg(feature = "watermill")]
const CORRELATION_ID: &str = "correlation_id";

/// Opt-in [`WatermillMetadataCodec`] behavior plus Go Watermill correlation IDs.
///
/// Maps nonempty `Message::correlation_uid` to `correlation_id` and restores
/// it on read, retaining the header. Conflicting explicit values fail before
/// publication. No ID is generated. Trace headers pass through unchanged.
///
/// Register both sides on each participating stream, including dead letters.
///
/// ```
/// use eventbus_redis::{RedisBackend, WatermillCorrelationCodec};
/// use std::sync::Arc;
///
/// fn configure(backend: &RedisBackend) {
///     let codec = Arc::new(WatermillCorrelationCodec);
///     backend.set_stream_read_codec("orders", codec.clone());
///     backend.set_stream_write_codec("orders", codec);
/// }
/// ```
#[cfg(feature = "watermill")]
#[derive(Debug, Default, Clone, Copy)]
pub struct WatermillCorrelationCodec;

#[cfg(feature = "watermill")]
impl RedisStreamCodec for WatermillCorrelationCodec {
    fn name(&self) -> &str {
        "watermill-correlation"
    }

    fn encode_fields(
        &self,
        _ctx: EncodeContext<'_>,
        msg: &Message,
    ) -> Result<Vec<(String, Vec<u8>)>, EventBusError> {
        let mut metadata = enriched_metadata(msg)?;
        if let Some(id) = correlation_header(msg)? {
            metadata
                .entry(CORRELATION_ID.into())
                .or_insert_with(|| id.to_owned());
        }
        encode_watermill(msg, &metadata)
    }

    fn decode_fields(
        &self,
        ctx: DecodeContext<'_>,
        fields: &RedisStreamFields,
    ) -> Result<Message, EventBusError> {
        let mut msg = WatermillMetadataCodec.decode_fields(ctx, fields)?;
        msg.correlation_uid = msg
            .headers
            .get(CORRELATION_ID)
            .filter(|id| !id.is_empty())
            .cloned();
        Ok(msg)
    }

    fn can_decode(&self, fields: &RedisStreamFields) -> bool {
        WatermillMetadataCodec.can_decode(fields)
    }

    fn retry_metadata_matches(&self, original: &Message, decoded: &Message) -> bool {
        let Ok(expected) = correlation_header(original) else {
            return false;
        };
        WatermillMetadataCodec.retry_metadata_matches(original, decoded)
            && decoded.correlation_uid.as_deref() == expected.filter(|id| !id.is_empty())
            && decoded.headers.get(CORRELATION_ID).map(String::as_str) == expected
    }
}

#[cfg(feature = "watermill")]
fn correlation_header(msg: &Message) -> Result<Option<&str>, EventBusError> {
    let typed = msg.correlation_uid.as_deref().filter(|id| !id.is_empty());
    let header = msg.headers.get(CORRELATION_ID).map(String::as_str);
    if typed.zip(header).is_some_and(|(a, b)| a != b) {
        return Err(EventBusError::Validation(
            "conflicting Watermill metadata for correlation_id".into(),
        ));
    }
    Ok(typed.or(header))
}

#[cfg(feature = "watermill")]
const DEFAULT_KIND: &str = "watermill.message";
#[cfg(feature = "watermill")]
const DEFAULT_SOURCE: &str = "watermill";
#[cfg(feature = "watermill")]
const KIND_KEYS: &[&str] = &["event_type", "type", "kind"];
#[cfg(feature = "watermill")]
const SOURCE_KEYS: &[&str] = &["producer", "source"];
#[cfg(feature = "watermill")]
const KEY_KEYS: &[&str] = &["key", "partition_key"];
#[cfg(feature = "watermill")]
const CONTENT_KEYS: &[&str] = &[HEADER_CONTENT_TYPE, "content_type"];
#[cfg(feature = "watermill")]
const VERSION_KEYS: &[&str] = &[HEADER_EVENT_VERSION, "event_version"];

#[cfg(feature = "watermill")]
fn metadata_fields(msg: &Message) -> [(&'static [&'static str], Option<&str>); 6] {
    [
        (KIND_KEYS, Some(msg.kind.as_str())),
        (SOURCE_KEYS, Some(msg.source.as_str())),
        (KEY_KEYS, Some(msg.key.as_str())),
        (CONTENT_KEYS, msg.content_type.as_deref()),
        (VERSION_KEYS, msg.event_version.as_deref()),
        (
            &[HEADER_IDEMPOTENCY_KEY][..],
            msg.idempotency_key.as_deref(),
        ),
    ]
    .map(|(names, value)| (names, value.filter(|s| !s.is_empty())))
}

/// Redis entry IDs are `<ms>-<seq>`; the leading milliseconds give a
/// redelivery-stable `occurred_at`.
#[cfg(feature = "watermill")]
fn occurred_at_from_redis_id(redis_id: &str) -> chrono::DateTime<chrono::Utc> {
    redis_id
        .split('-')
        .next()
        .and_then(|ms| ms.parse::<i64>().ok())
        .and_then(chrono::DateTime::from_timestamp_millis)
        .unwrap_or_else(chrono::Utc::now)
}

#[cfg(feature = "watermill")]
fn watermill_metadata(msg: &Message) -> HashMap<String, String> {
    let mut metadata = msg.headers.clone();
    // The UUID has its own entry field; re-encoding it as metadata would
    // accumulate a redundant key on every decode → encode bridge hop.
    metadata.remove(WATERMILL_UUID_FIELD);

    if let Some(content_type) = &msg.content_type {
        metadata
            .entry(HEADER_CONTENT_TYPE.to_string())
            .or_insert_with(|| content_type.clone());
    }
    if let Some(event_version) = &msg.event_version {
        metadata
            .entry(HEADER_EVENT_VERSION.to_string())
            .or_insert_with(|| event_version.clone());
    }
    if let Some(idempotency_key) = &msg.idempotency_key {
        metadata
            .entry(HEADER_IDEMPOTENCY_KEY.to_string())
            .or_insert_with(|| idempotency_key.clone());
    }

    metadata
}

#[cfg(feature = "watermill")]
fn first_header(headers: &HashMap<String, String>, names: &[&str]) -> Option<String> {
    names.iter().find_map(|name| headers.get(*name).cloned())
}

#[cfg(feature = "watermill")]
fn decode_utf8_field(fields: &RedisStreamFields, field: &str) -> Result<String, EventBusError> {
    let value = fields.get(field).ok_or_else(|| {
        EventBusError::Serialization(format!("watermill entry missing '{field}' field"))
    })?;

    std::str::from_utf8(value)
        .map(str::to_owned)
        .map_err(|err| EventBusError::source(format!("watermill {field} decode"), err))
}

#[cfg(feature = "watermill")]
fn decode_watermill_metadata(
    fields: &RedisStreamFields,
) -> Result<HashMap<String, String>, EventBusError> {
    match fields.get("metadata") {
        Some(metadata) if metadata.is_empty() => Ok(HashMap::new()),
        Some(metadata) => rmp_serde::from_slice(metadata)
            .map_err(|err| EventBusError::source("watermill metadata decode", err)),
        None => Ok(HashMap::new()),
    }
}

mod json {
    use serde::{Deserialize, Serialize};

    use eventbus_core::Message;

    use super::{Codec, EventBusError};

    /// JSON codec wrapping [`Message`] in a `{"message": ...}` envelope.
    ///
    /// The envelope shape matches Go's `redisStreamPayload` so producers and
    /// consumers from either language can read each other's streams.
    #[derive(Debug, Default, Clone, Copy)]
    pub struct JsonCodec;

    #[derive(Serialize)]
    struct PayloadRef<'a> {
        message: &'a Message,
    }

    #[derive(Deserialize)]
    struct PayloadOwned {
        message: Message,
    }

    impl Codec for JsonCodec {
        fn name(&self) -> &str {
            "json"
        }

        fn encode(&self, msg: &Message) -> Result<Vec<u8>, EventBusError> {
            // PayloadRef avoids cloning Message just to serialize it.
            serde_json::to_vec(&PayloadRef { message: msg })
                .map_err(|e| EventBusError::source("json encode", e))
        }

        fn decode(&self, bytes: &[u8]) -> Result<Message, EventBusError> {
            let payload: PayloadOwned = serde_json::from_slice(bytes)
                .map_err(|e| EventBusError::source("json decode", e))?;
            Ok(payload.message)
        }
    }

    #[cfg(test)]
    mod tests {
        use std::collections::HashMap;

        use chrono::Utc;

        use super::*;

        fn sample() -> Message {
            Message {
                uid: "u".into(),
                topic: eventbus_core::Topic::new("t").expect("topic"),
                key: "k".into(),
                kind: "Kind".into(),
                source: "s".into(),
                occurred_at: Utc::now(),
                headers: HashMap::new(),
                payload: bytes::Bytes::from_static(b"hello"),
                content_type: Some("application/json".into()),
                event_version: Some("v1".into()),
                idempotency_key: Some("idem".into()),
                expires_at: None,
                trace_uid: None,
                correlation_uid: None,
            }
        }

        #[test]
        fn round_trip_preserves_message() {
            let codec = JsonCodec;
            let msg = sample();
            let bytes = codec.encode(&msg).expect("encode");
            let decoded = codec.decode(&bytes).expect("decode");
            assert_eq!(decoded.uid, msg.uid);
            assert_eq!(decoded.topic, msg.topic);
            assert_eq!(decoded.payload, msg.payload);
        }

        #[test]
        fn wire_format_uses_message_envelope() {
            let codec = JsonCodec;
            let bytes = codec.encode(&sample()).expect("encode");
            let value: serde_json::Value = serde_json::from_slice(&bytes).expect("json value");
            assert!(
                value
                    .get("message")
                    .is_some_and(serde_json::Value::is_object),
                "wire format must match Go's redisStreamPayload, got: {value}"
            );
        }
    }
}

#[cfg(test)]
mod stream_codec_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use chrono::Utc;
    use eventbus_core::{Codec, Message, Topic};

    use super::{DecodeContext, EncodeContext, EnvelopeStreamCodec, RedisStreamCodec};
    use crate::codec::JsonCodec;

    fn sample_message() -> Message {
        Message {
            uid: "msg-json".into(),
            topic: Topic::new("native.events").expect("topic"),
            key: "key-1".into(),
            kind: "native.kind".into(),
            source: "test".into(),
            occurred_at: Utc::now(),
            headers: HashMap::new(),
            payload: bytes::Bytes::from_static(b"hello-json"),
            content_type: Some("application/json".into()),
            event_version: Some("v1".into()),
            idempotency_key: Some("idem-json".into()),
            expires_at: None,
            trace_uid: None,
            correlation_uid: None,
        }
    }

    #[test]
    fn envelope_stream_codec_writes_single_message_field() {
        let codec = EnvelopeStreamCodec::default();
        let message = sample_message();
        let expected = JsonCodec.encode(&message).expect("json encode");
        let fields = codec
            .encode_fields(
                EncodeContext {
                    stream: "native.events",
                },
                &message,
            )
            .expect("encode fields");

        assert_eq!(fields, vec![("message".to_string(), expected)]);
    }

    #[test]
    fn envelope_stream_codec_decodes_existing_message_field() {
        let message = sample_message();
        let bytes = JsonCodec.encode(&message).expect("json encode");
        let fields = HashMap::from([("message".to_string(), bytes)]);
        let codec = EnvelopeStreamCodec::default();

        let decoded = codec
            .decode_fields(
                DecodeContext {
                    stream: "native.events",
                    redis_id: "1-0",
                },
                &fields,
            )
            .expect("decode fields");

        assert_eq!(decoded.uid, "msg-json");
        assert_eq!(decoded.topic.as_str(), "native.events");
        assert_eq!(decoded.payload, bytes::Bytes::from_static(b"hello-json"));
    }

    #[test]
    fn envelope_stream_codec_wraps_custom_core_codec() {
        #[derive(Debug)]
        struct ConstantCodec;

        impl Codec for ConstantCodec {
            fn name(&self) -> &str {
                "constant"
            }

            fn encode(&self, _msg: &Message) -> Result<Vec<u8>, eventbus_core::EventBusError> {
                Ok(b"constant-wire".to_vec())
            }

            fn decode(&self, _bytes: &[u8]) -> Result<Message, eventbus_core::EventBusError> {
                Ok(sample_message())
            }
        }

        let codec = EnvelopeStreamCodec::from_core_codec(Arc::new(ConstantCodec));
        let fields = codec
            .encode_fields(
                EncodeContext {
                    stream: "native.events",
                },
                &sample_message(),
            )
            .expect("encode fields");

        assert_eq!(
            fields,
            vec![("message".to_string(), b"constant-wire".to_vec())]
        );
    }

    #[test]
    fn auto_detect_default_decodes_envelope_entries_regardless_of_features() {
        let message = sample_message();
        let fields = HashMap::from([(
            "message".to_string(),
            JsonCodec.encode(&message).expect("json encode"),
        )]);
        let codec = super::AutoDetectRedisStreamCodec::default();

        let decoded = codec
            .decode_fields(
                DecodeContext {
                    stream: "native.events",
                    redis_id: "1-0",
                },
                &fields,
            )
            .expect("default auto-detect must decode envelope entries");

        assert_eq!(decoded.uid, "msg-json");
    }
}

#[cfg(all(test, feature = "watermill"))]
mod watermill_stream_codec_tests {
    use std::collections::HashMap;

    use bytes::Bytes;
    use eventbus_core::{
        EventBusError, Message, HEADER_CONTENT_TYPE, HEADER_EVENT_VERSION, HEADER_IDEMPOTENCY_KEY,
    };
    use rmp_serde::to_vec_named;

    use super::{
        DecodeContext, EncodeContext, RedisStreamCodec, RedisStreamFields,
        WatermillCorrelationCodec, WatermillEventTimeCodec, WatermillMetadataCodec,
        WatermillStreamCodec,
    };

    fn sample_metadata() -> HashMap<String, String> {
        HashMap::from([
            (
                "event_type".to_string(),
                "billing.invoice.created".to_string(),
            ),
            ("producer".to_string(), "ledger-service".to_string()),
            ("content-type".to_string(), "application/json".to_string()),
            ("event-version".to_string(), "v3".to_string()),
            ("tenant".to_string(), "acme".to_string()),
        ])
    }

    fn canonical_fields() -> RedisStreamFields {
        HashMap::from([
            ("_watermill_message_uuid".to_string(), b"wm-123".to_vec()),
            (
                "metadata".to_string(),
                to_vec_named(&sample_metadata()).expect("metadata"),
            ),
            ("payload".to_string(), br#"{"ok":true}"#.to_vec()),
        ])
    }

    fn decode_context() -> DecodeContext<'static> {
        DecodeContext {
            stream: "billing.invoices",
            redis_id: "1710000000000-0",
        }
    }

    fn sample_message() -> Message {
        Message {
            uid: "wm-encode-1".into(),
            topic: eventbus_core::Topic::new("billing.invoices").expect("topic"),
            key: "wm-encode-1".into(),
            kind: "billing.invoice.created".into(),
            source: "ledger-service".into(),
            occurred_at: chrono::Utc::now(),
            headers: sample_metadata(),
            payload: Bytes::from_static(br#"{"ok":true}"#),
            content_type: Some("application/json".into()),
            event_version: Some("v3".into()),
            idempotency_key: Some("wm-encode-1".into()),
            expires_at: None,
            trace_uid: None,
            correlation_uid: None,
        }
    }

    fn encoded_headers(codec: &dyn RedisStreamCodec, msg: &Message) -> HashMap<String, String> {
        let fields: RedisStreamFields = codec
            .encode_fields(EncodeContext { stream: "events" }, msg)
            .unwrap()
            .into_iter()
            .collect();
        rmp_serde::from_slice(&fields["metadata"]).unwrap()
    }

    fn roundtrip_time(msg: &Message, redis_id: &str) -> Message {
        let fields = WatermillEventTimeCodec
            .encode_fields(EncodeContext { stream: "events" }, msg)
            .unwrap()
            .into_iter()
            .collect();
        WatermillEventTimeCodec
            .decode_fields(
                DecodeContext {
                    stream: "events",
                    redis_id,
                },
                &fields,
            )
            .unwrap()
    }

    #[test]
    fn event_time_requires_declaration_and_never_promotes_entry_time() {
        let mut msg = sample_message();
        msg.occurred_at = "2024-01-01T00:00:00.123456789Z".parse().unwrap();
        let first = roundtrip_time(&msg, "1700000000000-1");
        let retry = roundtrip_time(&first, "1700000100000-0");
        assert_eq!(first.occurred_at.timestamp_millis(), 1700000000000);
        assert_eq!(retry.occurred_at.timestamp_millis(), 1700000100000);
        assert!(WatermillEventTimeCodec::declared_time(&retry)
            .unwrap()
            .is_none());
        assert!(WatermillEventTimeCodec.retry_metadata_matches(&first, &retry));
        assert!(!encoded_headers(&WatermillEventTimeCodec, &msg)
            .contains_key(WatermillEventTimeCodec::HEADER));
        WatermillEventTimeCodec::declare(&mut msg).unwrap();
        assert_eq!(
            msg.headers[WatermillEventTimeCodec::HEADER],
            "2024-01-01T00:00:00.123456789Z"
        );
        let decoded = roundtrip_time(&msg, "0-0");
        assert_eq!(decoded.occurred_at, msg.occurred_at);
        assert!(WatermillEventTimeCodec.retry_metadata_matches(&msg, &decoded));
        assert!(!WatermillEventTimeCodec.retry_metadata_matches(&msg, &retry));
        let fields = WatermillEventTimeCodec
            .encode_fields(EncodeContext { stream: "events" }, &msg)
            .unwrap()
            .into_iter()
            .collect();
        for old in [
            &WatermillStreamCodec as &dyn RedisStreamCodec,
            &WatermillMetadataCodec,
            &WatermillCorrelationCodec,
        ] {
            let legacy = old.decode_fields(decode_context(), &fields).unwrap();
            assert_eq!(legacy.occurred_at.timestamp_millis(), 1710000000000);
            assert_eq!(
                legacy.headers[WatermillEventTimeCodec::HEADER],
                msg.headers[WatermillEventTimeCodec::HEADER]
            );
            assert!(!WatermillEventTimeCodec.retry_metadata_matches(&msg, &legacy));
        }
    }

    #[test]
    fn event_time_compares_instants_without_overwriting_explicit_headers() {
        let mut msg = sample_message();
        for fraction in ["", ".001", ".000003", ".000000007"] {
            let offset = format!("2024-04-01T08:00:00{fraction}+08:00");
            msg.occurred_at = format!("2024-04-01T00:00:00{fraction}Z").parse().unwrap();
            msg.headers
                .insert(WatermillEventTimeCodec::HEADER.into(), offset.clone());
            WatermillEventTimeCodec::declare(&mut msg).unwrap();
            let decoded = roundtrip_time(&msg, "1-0");
            assert_eq!(decoded.occurred_at, msg.occurred_at);
            assert_eq!(decoded.headers[WatermillEventTimeCodec::HEADER], offset);
        }
        msg.occurred_at += chrono::Duration::nanoseconds(1);
        assert!(WatermillEventTimeCodec::declare(&mut msg).is_err());
        assert!(matches!(
            WatermillEventTimeCodec.encode_fields(EncodeContext { stream: "events" }, &msg),
            Err(EventBusError::Validation(_))
        ));
    }

    #[test]
    fn invalid_event_time_is_rejected_locally_but_forwarded_without_poisoning_delivery() {
        for invalid in [
            "",
            "private-invalid",
            "2024-02-30T12:00:00Z",
            "2024-01-02T03:04:05z",
            "2024-01-02T03:04:05−03:00",
            "2024-01-01T01:02:03.1234567890Z",
            "2024-01-01T01:02:03+25:00",
            "2016-12-31T23:59:60Z",
        ] {
            let mut msg = sample_message();
            msg.headers
                .insert(WatermillEventTimeCodec::HEADER.into(), invalid.into());
            assert!(WatermillEventTimeCodec::declare(&mut msg).is_err());
            let ctx = EncodeContext { stream: "events" };
            assert!(matches!(
                WatermillEventTimeCodec.encode_fields(ctx, &msg),
                Err(EventBusError::Validation(_))
            ));
            let fields = WatermillStreamCodec
                .encode_fields(ctx, &msg)
                .unwrap()
                .into_iter()
                .collect();
            let received = WatermillEventTimeCodec
                .decode_fields(decode_context(), &fields)
                .unwrap();
            assert!(WatermillEventTimeCodec::declared_time(&received).is_err());
            assert_eq!(received.occurred_at.timestamp_millis(), 1710000000000);
            let retried = roundtrip_time(&received, "0-0");
            assert_eq!(retried.headers[WatermillEventTimeCodec::HEADER], invalid);
            assert!(WatermillEventTimeCodec.retry_metadata_matches(&received, &retried));
        }
    }

    #[test]
    fn correlation_is_opt_in_and_never_synthesized() {
        let codec = WatermillCorrelationCodec;
        for (typed, header, expected) in [
            (None, None, None),
            (Some(""), None, None),
            (None, Some(""), Some("")),
            (Some(""), Some("go"), Some("go")),
            (None, Some("go"), Some("go")),
            (Some("rust"), None, Some("rust")),
            (Some("请求"), Some("请求"), Some("请求")),
        ] {
            let mut msg = sample_message();
            msg.correlation_uid = typed.map(str::to_owned);
            if let Some(value) = header {
                msg.headers.insert("correlation_id".into(), value.into());
            }
            let fields = codec
                .encode_fields(EncodeContext { stream: "events" }, &msg)
                .unwrap()
                .into_iter()
                .collect();
            let decoded = codec.decode_fields(decode_context(), &fields).unwrap();
            assert_eq!(
                decoded.headers.get("correlation_id").map(String::as_str),
                expected
            );
            assert_eq!(
                decoded.correlation_uid.as_deref(),
                expected.filter(|id| !id.is_empty())
            );
            assert!(codec.retry_metadata_matches(&msg, &decoded));
            for old in [
                &WatermillStreamCodec as &dyn RedisStreamCodec,
                &WatermillMetadataCodec,
            ] {
                assert_eq!(
                    encoded_headers(old, &msg)
                        .get("correlation_id")
                        .map(String::as_str),
                    header
                );
                let legacy = old.decode_fields(decode_context(), &fields).unwrap();
                assert!(legacy.correlation_uid.is_none());
                assert_eq!(legacy.headers, decoded.headers);
            }
        }
    }

    #[test]
    fn correlation_conflicts_reject_the_entry_without_leaking_ids() {
        for value in ["", "private-header"] {
            let mut msg = sample_message();
            msg.correlation_uid = Some("private-typed".into());
            msg.headers.insert("correlation_id".into(), value.into());
            let err = WatermillCorrelationCodec
                .encode_fields(EncodeContext { stream: "events" }, &msg)
                .unwrap_err();
            assert!(
                matches!(err, EventBusError::Validation(ref reason) if reason == "conflicting Watermill metadata for correlation_id")
            );
            assert!(!WatermillCorrelationCodec.retry_metadata_matches(&msg, &msg));
        }
    }

    #[test]
    fn routing_enrichment_requires_opt_in() {
        let mut msg = sample_message();
        msg.headers.clear();
        let legacy = encoded_headers(&WatermillStreamCodec, &msg);
        assert_eq!(
            legacy,
            HashMap::from([
                ("content-type".into(), "application/json".into()),
                ("event-version".into(), "v3".into()),
                ("idempotency-key".into(), msg.uid.clone()),
            ])
        );
        let mut enhanced = encoded_headers(&WatermillMetadataCodec, &msg);
        assert_eq!(enhanced.remove("event_type"), Some(msg.kind));
        assert_eq!(enhanced.remove("producer"), Some(msg.source));
        assert_eq!(enhanced.remove("key"), Some(msg.key));
        assert_eq!(enhanced, legacy);
    }

    #[test]
    fn equal_aliases_keep_their_spelling_and_unknown_headers_survive() {
        let mut msg = sample_message();
        msg.headers = HashMap::from([
            ("type".into(), msg.kind.clone()),
            ("kind".into(), msg.kind.clone()),
            ("source".into(), msg.source.clone()),
            ("partition_key".into(), msg.key.clone()),
            ("content_type".into(), "application/json".into()),
            ("event_version".into(), "v3".into()),
            ("idempotency-key".into(), msg.uid.clone()),
            ("name".into(), "go.Invoice".into()),
            ("custom".into(), "".into()),
        ]);
        assert_eq!(encoded_headers(&WatermillMetadataCodec, &msg), msg.headers);
    }

    #[test]
    fn conflicts_fail_without_disclosing_values_or_changing_legacy_writes() {
        for key in [
            "event_type",
            "type",
            "kind",
            "producer",
            "source",
            "key",
            "partition_key",
            "content-type",
            "content_type",
            "event-version",
            "event_version",
            "idempotency-key",
        ] {
            let mut msg = sample_message();
            msg.headers.clear();
            msg.headers.insert(key.into(), "private-value".into());
            let err = WatermillMetadataCodec
                .encode_fields(EncodeContext { stream: "events" }, &msg)
                .unwrap_err();
            assert!(
                matches!(err, eventbus_core::EventBusError::Validation(_)),
                "{key}"
            );
            assert!(!err.to_string().contains("private-value"));
            assert_eq!(
                encoded_headers(&WatermillStreamCodec, &msg)[key],
                "private-value"
            );
        }
        let mut msg = sample_message();
        msg.content_type = None;
        msg.headers.insert("content_type".into(), "".into());
        assert!(WatermillMetadataCodec
            .encode_fields(EncodeContext { stream: "events" }, &msg)
            .is_err());
    }

    #[test]
    fn forwarded_defaults_and_empty_values_do_not_create_routing_metadata() {
        let mut fields = canonical_fields();
        fields.remove("metadata");
        let mut msg = WatermillStreamCodec
            .decode_fields(decode_context(), &fields)
            .unwrap();
        msg.content_type = Some(String::new());
        msg.event_version = Some(String::new());
        let headers = encoded_headers(&WatermillMetadataCodec, &msg);
        assert_eq!(
            headers,
            HashMap::from([("idempotency-key".into(), msg.uid.clone())])
        );
        msg.headers.clear();
        let headers = encoded_headers(&WatermillMetadataCodec, &msg);
        assert_eq!(headers["event_type"], "watermill.message");
        assert_eq!(headers["producer"], "watermill");
    }

    #[test]
    fn watermill_stream_codec_decodes_canonical_entry() {
        let codec = WatermillStreamCodec;
        let decoded = codec
            .decode_fields(decode_context(), &canonical_fields())
            .expect("decode");

        assert_eq!(decoded.uid, "wm-123");
        assert_eq!(decoded.topic.as_str(), "billing.invoices");
        assert_eq!(decoded.headers.get("tenant"), Some(&"acme".to_string()));
        assert_eq!(
            decoded
                .headers
                .get("_watermill_message_uuid")
                .map(String::as_str),
            Some("wm-123")
        );
        assert_eq!(
            decoded
                .headers
                .get(HEADER_IDEMPOTENCY_KEY)
                .map(String::as_str),
            Some("wm-123")
        );
        assert_eq!(decoded.kind, "billing.invoice.created");
        assert_eq!(decoded.source, "ledger-service");
        assert_eq!(decoded.content_type.as_deref(), Some("application/json"));
        assert_eq!(decoded.event_version.as_deref(), Some("v3"));
        assert_eq!(decoded.idempotency_key.as_deref(), Some("wm-123"));
        assert_eq!(decoded.payload, Bytes::from_static(br#"{"ok":true}"#));
    }

    #[test]
    fn watermill_stream_codec_decodes_without_metadata_using_defaults() {
        let codec = WatermillStreamCodec;
        let fields = HashMap::from([
            (
                "_watermill_message_uuid".to_string(),
                b"wm-no-meta".to_vec(),
            ),
            ("payload".to_string(), b"raw-payload".to_vec()),
        ]);

        let decoded = codec
            .decode_fields(decode_context(), &fields)
            .expect("decode");

        assert_eq!(decoded.kind, "watermill.message");
        assert_eq!(decoded.source, "watermill");
        assert_eq!(
            decoded
                .headers
                .get("_watermill_message_uuid")
                .map(String::as_str),
            Some("wm-no-meta")
        );
        assert_eq!(
            decoded
                .headers
                .get(HEADER_IDEMPOTENCY_KEY)
                .map(String::as_str),
            Some("wm-no-meta")
        );
        assert_eq!(decoded.idempotency_key.as_deref(), Some("wm-no-meta"));
        assert_eq!(decoded.payload, Bytes::from_static(b"raw-payload"));
    }

    #[test]
    fn watermill_stream_codec_decodes_empty_metadata_field_using_defaults() {
        let codec = WatermillStreamCodec;
        let fields = HashMap::from([
            (
                "_watermill_message_uuid".to_string(),
                b"wm-empty-meta".to_vec(),
            ),
            ("metadata".to_string(), Vec::new()),
            ("payload".to_string(), b"raw-payload".to_vec()),
        ]);

        let decoded = codec
            .decode_fields(decode_context(), &fields)
            .expect("decode empty metadata");

        assert_eq!(decoded.uid, "wm-empty-meta");
        assert_eq!(decoded.kind, "watermill.message");
        assert_eq!(decoded.source, "watermill");
        assert_eq!(
            decoded
                .headers
                .get(HEADER_IDEMPOTENCY_KEY)
                .map(String::as_str),
            Some("wm-empty-meta")
        );
        assert_eq!(decoded.payload, Bytes::from_static(b"raw-payload"));
    }

    #[test]
    fn watermill_stream_codec_preserves_metadata_idempotency_key() {
        let codec = WatermillStreamCodec;
        let mut metadata = sample_metadata();
        metadata.insert(
            HEADER_IDEMPOTENCY_KEY.to_string(),
            "metadata-idem".to_string(),
        );
        let fields = HashMap::from([
            ("_watermill_message_uuid".to_string(), b"wm-123".to_vec()),
            (
                "metadata".to_string(),
                to_vec_named(&metadata).expect("metadata"),
            ),
            ("payload".to_string(), b"raw-payload".to_vec()),
        ]);

        let decoded = codec
            .decode_fields(decode_context(), &fields)
            .expect("decode");

        assert_eq!(decoded.uid, "wm-123");
        assert_eq!(decoded.idempotency_key.as_deref(), Some("metadata-idem"));
        assert_eq!(
            decoded
                .headers
                .get(HEADER_IDEMPOTENCY_KEY)
                .map(String::as_str),
            Some("metadata-idem")
        );
    }

    #[test]
    fn watermill_stream_codec_errors_when_uuid_missing() {
        let codec = WatermillStreamCodec;
        let fields = HashMap::from([
            (
                "metadata".to_string(),
                to_vec_named(&sample_metadata()).expect("metadata"),
            ),
            ("payload".to_string(), b"raw-payload".to_vec()),
        ]);

        let err = codec
            .decode_fields(decode_context(), &fields)
            .expect_err("missing uuid should fail");

        assert!(
            err.to_string().contains("_watermill_message_uuid"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn watermill_stream_codec_errors_when_payload_missing() {
        let codec = WatermillStreamCodec;
        let mut fields = canonical_fields();
        fields.remove("payload");

        let err = codec
            .decode_fields(decode_context(), &fields)
            .expect_err("missing payload should fail");

        assert!(
            err.to_string().contains("payload"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn watermill_stream_codec_errors_when_metadata_is_corrupt() {
        let codec = WatermillStreamCodec;
        let fields = HashMap::from([
            (
                "_watermill_message_uuid".to_string(),
                b"wm-bad-meta".to_vec(),
            ),
            ("metadata".to_string(), vec![0xc1, 0x00, 0xff]),
            ("payload".to_string(), b"raw-payload".to_vec()),
        ]);

        let err = codec
            .decode_fields(decode_context(), &fields)
            .expect_err("corrupt metadata should fail");

        assert!(
            err.to_string().contains("metadata"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn watermill_stream_codec_errors_when_metadata_value_is_not_string() {
        let codec = WatermillStreamCodec;
        let metadata = HashMap::from([("event_type".to_string(), 7_u64)]);
        let fields = HashMap::from([
            (
                "_watermill_message_uuid".to_string(),
                b"wm-bad-meta-value".to_vec(),
            ),
            (
                "metadata".to_string(),
                to_vec_named(&metadata).expect("metadata"),
            ),
            ("payload".to_string(), b"raw-payload".to_vec()),
        ]);

        let err = codec
            .decode_fields(decode_context(), &fields)
            .expect_err("non-string metadata should fail");

        assert!(
            err.to_string().contains("metadata"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn watermill_stream_codec_writes_canonical_entry() {
        let codec = WatermillStreamCodec;
        let fields = codec
            .encode_fields(
                EncodeContext {
                    stream: "billing.invoices",
                },
                &sample_message(),
            )
            .expect("encode");

        let fields = HashMap::<_, _>::from_iter(fields);
        assert_eq!(
            fields.get("_watermill_message_uuid"),
            Some(&b"wm-encode-1".to_vec())
        );
        let encoded_metadata = fields
            .get("metadata")
            .expect("metadata field should be present");
        let decoded_metadata: HashMap<String, String> =
            rmp_serde::from_slice(encoded_metadata).expect("metadata should decode");
        // Typed fields absent from the headers are hoisted into metadata.
        let mut expected_metadata = sample_metadata();
        expected_metadata.insert(
            HEADER_IDEMPOTENCY_KEY.to_string(),
            "wm-encode-1".to_string(),
        );
        assert_eq!(decoded_metadata, expected_metadata);
        assert_eq!(fields.get("payload"), Some(&br#"{"ok":true}"#.to_vec()));
    }

    #[test]
    fn watermill_stream_codec_encode_omits_reserved_uuid_header() {
        let codec = WatermillStreamCodec;
        let mut msg = sample_message();
        msg.headers.insert(
            "_watermill_message_uuid".to_string(),
            "stale-uuid-from-previous-decode".to_string(),
        );

        let fields = codec
            .encode_fields(
                EncodeContext {
                    stream: "billing.invoices",
                },
                &msg,
            )
            .expect("encode");

        let fields = HashMap::<_, _>::from_iter(fields);
        assert_eq!(
            fields.get("_watermill_message_uuid"),
            Some(&b"wm-encode-1".to_vec()),
            "uuid field must come from msg.uid, not headers"
        );
        let decoded_metadata: HashMap<String, String> =
            rmp_serde::from_slice(fields.get("metadata").expect("metadata"))
                .expect("metadata should decode");
        assert!(
            !decoded_metadata.contains_key("_watermill_message_uuid"),
            "reserved uuid key must not round-trip into metadata"
        );
    }

    #[test]
    fn watermill_stream_codec_derives_occurred_at_from_redis_entry_id() {
        let codec = WatermillStreamCodec;
        let decoded = codec
            .decode_fields(decode_context(), &canonical_fields())
            .expect("decode");

        assert_eq!(
            decoded.occurred_at,
            chrono::DateTime::from_timestamp_millis(1_710_000_000_000).expect("timestamp"),
            "occurred_at must come from the entry id, stable across redeliveries"
        );
    }

    #[test]
    fn watermill_stream_codec_writes_typed_fields_into_metadata() {
        let codec = WatermillStreamCodec;
        let mut msg = sample_message();
        msg.headers = HashMap::new();
        msg.content_type = Some("application/cloudevents+json".into());
        msg.event_version = Some("v9".into());
        msg.idempotency_key = Some("typed-idem".into());

        let fields = codec
            .encode_fields(
                EncodeContext {
                    stream: "billing.invoices",
                },
                &msg,
            )
            .expect("encode");

        let fields = HashMap::<_, _>::from_iter(fields);
        let encoded_metadata = fields
            .get("metadata")
            .expect("metadata field should be present");
        let decoded_metadata: HashMap<String, String> =
            rmp_serde::from_slice(encoded_metadata).expect("metadata should decode");

        assert_eq!(
            decoded_metadata
                .get(HEADER_CONTENT_TYPE)
                .map(String::as_str),
            Some("application/cloudevents+json")
        );
        assert_eq!(
            decoded_metadata
                .get(HEADER_EVENT_VERSION)
                .map(String::as_str),
            Some("v9")
        );
        assert_eq!(
            decoded_metadata
                .get(HEADER_IDEMPOTENCY_KEY)
                .map(String::as_str),
            Some("typed-idem")
        );
    }

    #[test]
    fn watermill_stream_codec_detects_canonical_entries() {
        let codec = WatermillStreamCodec;
        let fields = canonical_fields();

        assert!(codec.can_decode(&fields));
        assert!(!codec.can_decode(&HashMap::from([(
            "_watermill_message_uuid".to_string(),
            b"wm-only".to_vec(),
        )])));
    }
}

#[cfg(all(test, feature = "watermill"))]
mod auto_detect_stream_codec_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use chrono::Utc;
    use eventbus_core::{Codec, Message, Topic};

    use super::{
        AutoDetectRedisStreamCodec, DecodeContext, EnvelopeStreamCodec, JsonCodec,
        RedisStreamCodec, WatermillStreamCodec,
    };

    fn sample_message() -> Message {
        Message {
            uid: "json-id".into(),
            topic: Topic::new("native.events").expect("topic"),
            key: String::new(),
            kind: "native.kind".into(),
            source: "test".into(),
            occurred_at: Utc::now(),
            headers: HashMap::new(),
            payload: bytes::Bytes::from_static(b"json-payload"),
            content_type: None,
            event_version: None,
            idempotency_key: None,
            expires_at: None,
            trace_uid: None,
            correlation_uid: None,
        }
    }

    #[test]
    fn auto_detect_decodes_eventbus_json_before_watermill() {
        let fields = HashMap::from([(
            "message".to_string(),
            JsonCodec.encode(&sample_message()).expect("json encode"),
        )]);
        let codec = AutoDetectRedisStreamCodec::new(vec![
            Arc::new(EnvelopeStreamCodec::default()),
            Arc::new(WatermillStreamCodec),
        ]);

        let decoded = codec
            .decode_fields(
                DecodeContext {
                    stream: "native.events",
                    redis_id: "1-0",
                },
                &fields,
            )
            .expect("auto decode json");

        assert_eq!(decoded.uid, "json-id");
        assert_eq!(decoded.payload, bytes::Bytes::from_static(b"json-payload"));
    }

    #[test]
    fn auto_detect_decodes_watermill_when_watermill_fields_exist() {
        let fields = HashMap::from([
            ("_watermill_message_uuid".to_string(), b"wm-auto".to_vec()),
            ("payload".to_string(), b"raw".to_vec()),
        ]);
        let codec = AutoDetectRedisStreamCodec::new(vec![
            Arc::new(EnvelopeStreamCodec::default()),
            Arc::new(WatermillStreamCodec),
        ]);

        let decoded = codec
            .decode_fields(
                DecodeContext {
                    stream: "mapset.auto",
                    redis_id: "2-0",
                },
                &fields,
            )
            .expect("auto decode watermill");

        assert_eq!(decoded.uid, "wm-auto");
        assert_eq!(decoded.topic.as_str(), "mapset.auto");
        assert_eq!(decoded.payload, bytes::Bytes::from_static(b"raw"));
    }

    #[test]
    fn auto_detect_continues_after_matching_codec_decode_error() {
        let fields = HashMap::from([
            ("message".to_string(), b"not-json".to_vec()),
            (
                "_watermill_message_uuid".to_string(),
                b"wm-fallback".to_vec(),
            ),
            ("payload".to_string(), b"raw-fallback".to_vec()),
        ]);
        let codec = AutoDetectRedisStreamCodec::new(vec![
            Arc::new(EnvelopeStreamCodec::default()),
            Arc::new(WatermillStreamCodec),
        ]);

        let decoded = codec
            .decode_fields(
                DecodeContext {
                    stream: "mapset.auto",
                    redis_id: "2-1",
                },
                &fields,
            )
            .expect("auto decode fallback");

        assert_eq!(decoded.uid, "wm-fallback");
        assert_eq!(decoded.payload, bytes::Bytes::from_static(b"raw-fallback"));
    }

    #[test]
    fn auto_detect_reports_field_names_when_no_codec_matches() {
        let fields = HashMap::from([
            ("payload".to_string(), b"raw".to_vec()),
            ("unknown".to_string(), b"value".to_vec()),
        ]);
        let codec = AutoDetectRedisStreamCodec::with_watermill();

        let err = codec
            .decode_fields(
                DecodeContext {
                    stream: "unknown.stream",
                    redis_id: "3-0",
                },
                &fields,
            )
            .expect_err("unknown fields should fail");

        let message = err.to_string();
        assert!(message.contains("payload"), "unexpected error: {err}");
        assert!(message.contains("unknown"), "unexpected error: {err}");
    }

    #[test]
    fn auto_detect_is_decode_only() {
        let codec = AutoDetectRedisStreamCodec::default();
        let err = codec
            .encode_fields(
                super::EncodeContext {
                    stream: "native.events",
                },
                &sample_message(),
            )
            .expect_err("auto-detect writes should fail");

        assert!(
            err.to_string().contains("writes"),
            "unexpected error: {err}"
        );
    }
}
