use chrono::{DateTime, Datelike, SecondsFormat, Utc};
use eventbus_core::{EventBusError, Message};

use super::{
    DecodeContext, EncodeContext, RedisStreamCodec, RedisStreamFields, WatermillCorrelationCodec,
    WATERMILL_UUID_FIELD,
};

/// Opt-in Watermill correlation codec with explicit event time preservation.
///
/// Register this codec for both reading and writing, including dead-letter
/// streams. Only call [`Self::declare`] when the producer knows the event time.
/// Without a declaration the reader uses the Redis entry time as before.
///
/// ```
/// use eventbus_core::{EventBusError, Message};
/// use eventbus_redis::{RedisBackend, WatermillEventTimeCodec};
/// use std::sync::Arc;
///
/// fn configure(backend: &RedisBackend) {
///     let codec = Arc::new(WatermillEventTimeCodec);
///     backend.set_stream_read_codec("orders", codec.clone());
///     backend.set_stream_write_codec("orders", codec);
/// }
///
/// fn prepare(msg: &mut Message) -> Result<(), EventBusError> {
///     // The producer has already set msg.occurred_at to the business time.
///     WatermillEventTimeCodec::declare(msg)
/// }
/// ```
#[derive(Debug, Default, Clone, Copy)]
pub struct WatermillEventTimeCodec;

impl WatermillEventTimeCodec {
    /// Project convention for a UTF-8 RFC 3339 timestamp, not a Watermill default.
    pub const HEADER: &'static str = "eventbus.occurred_at";

    /// Declare the current `occurred_at` in UTC. An existing declaration must
    /// represent the same instant. Never silently replace a conflicting value.
    pub fn declare(msg: &mut Message) -> Result<(), EventBusError> {
        if let Some(time) = Self::declared_time(msg)? {
            return check_time(msg, time);
        }
        if !representable(msg.occurred_at) {
            return Err(invalid_time());
        }
        msg.headers.insert(
            Self::HEADER.into(),
            msg.occurred_at.to_rfc3339_opts(SecondsFormat::AutoSi, true),
        );
        Ok(())
    }

    /// Inspect the original header even when decoding fell back to Redis time.
    /// Missing headers yield `Ok(None)`. Invalid values yield a validation error.
    pub fn declared_time(msg: &Message) -> Result<Option<DateTime<Utc>>, EventBusError> {
        msg.headers
            .get(Self::HEADER)
            .map(|s| parse_time(s))
            .transpose()
    }
}

fn invalid_time() -> EventBusError {
    EventBusError::Validation("invalid Watermill eventbus.occurred_at".into())
}

fn representable(time: DateTime<Utc>) -> bool {
    (0..=9999).contains(&time.year()) && time.timestamp_subsec_nanos() < 1_000_000_000
}

fn parse_time(raw: &str) -> Result<DateTime<Utc>, EventBusError> {
    // Go's RFC3339Nano representation has a four-digit year and at most
    // nine fractional digits. Reject excess precision instead of truncating.
    if raw.len() > 35
        || !raw.is_ascii()
        || raw.ends_with('z')
        || raw.as_bytes().get(10) != Some(&b'T')
        || raw
            .split_once('.')
            .is_some_and(|(_, tail)| tail.bytes().take_while(u8::is_ascii_digit).count() > 9)
    {
        return Err(invalid_time());
    }
    let time = DateTime::parse_from_rfc3339(raw)
        .map_err(|_| invalid_time())?
        .with_timezone(&Utc);
    if !representable(time) {
        return Err(invalid_time());
    }
    Ok(time)
}

fn check_time(msg: &Message, time: DateTime<Utc>) -> Result<(), EventBusError> {
    if time != msg.occurred_at {
        return Err(EventBusError::Validation(
            "conflicting Watermill eventbus.occurred_at".into(),
        ));
    }
    Ok(())
}

impl RedisStreamCodec for WatermillEventTimeCodec {
    fn name(&self) -> &str {
        "watermill-event-time"
    }

    fn encode_fields(
        &self,
        ctx: EncodeContext<'_>,
        msg: &Message,
    ) -> Result<Vec<(String, Vec<u8>)>, EventBusError> {
        match Self::declared_time(msg) {
            Ok(Some(time)) => check_time(msg, time)?,
            Ok(None) => {}
            // Like the base codec, recognize forwarded messages by the decoder's
            // UUID marker. A bad optional header must not strand retries or DLQ.
            Err(_) if msg.headers.get(WATERMILL_UUID_FIELD) == Some(&msg.uid) => {}
            Err(err) => return Err(err),
        }
        WatermillCorrelationCodec.encode_fields(ctx, msg)
    }

    fn decode_fields(
        &self,
        ctx: DecodeContext<'_>,
        fields: &RedisStreamFields,
    ) -> Result<Message, EventBusError> {
        let mut msg = WatermillCorrelationCodec.decode_fields(ctx, fields)?;
        // Preserve invalid headers for diagnostics without entering the
        // malformed-entry ACK path for an otherwise consumable message.
        if let Ok(Some(time)) = Self::declared_time(&msg) {
            msg.occurred_at = time;
        }
        Ok(msg)
    }

    fn can_decode(&self, fields: &RedisStreamFields) -> bool {
        WatermillCorrelationCodec.can_decode(fields)
    }

    fn retry_metadata_matches(&self, original: &Message, decoded: &Message) -> bool {
        if !WatermillCorrelationCodec.retry_metadata_matches(original, decoded) {
            return false;
        }
        match Self::declared_time(original) {
            Ok(Some(time)) => {
                original.occurred_at == time
                    && decoded.occurred_at == time
                    && matches!(Self::declared_time(decoded), Ok(Some(actual)) if actual == time)
            }
            // The retry probe uses a synthetic entry ID. Never compare
            // derived timestamps, only check that raw metadata survived.
            _ => original.headers.get(Self::HEADER) == decoded.headers.get(Self::HEADER),
        }
    }
}
