# eventbus-redis

[![Crates.io](https://img.shields.io/crates/v/eventbus-redis.svg)](https://crates.io/crates/eventbus-redis)
[![Docs.rs](https://docs.rs/eventbus-redis/badge.svg)](https://docs.rs/eventbus-redis)

Redis Streams `StreamBackend` for the [eventbus-contract](https://crates.io/crates/eventbus-contract) workspace, plus JSON and Redis field-level stream codecs.

## Use via the facade (recommended)

```toml
[dependencies]
eventbus-contract = { version = "0.3.3", features = ["redis"] }
redis = { version = "1", features = ["tokio-comp"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The example connects to a local Redis server on port 6379. The application
uses `redis::Client` directly and runs its async entry point on Tokio.

```rust
use eventbus_contract::core::stream::StreamBusOptions;
use eventbus_contract::redis::stream_bus_from_client;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = redis::Client::open("redis://127.0.0.1/")?;
    let _bus = stream_bus_from_client(client, StreamBusOptions::default()).await?;
    Ok(())
}
```

## Features

- `default = []` - base Redis support over `redis-rs` `tokio-comp`.
- `tls` - enable `rediss://` connections via `redis/tls-native-tls` + `redis/tokio-native-tls-comp`. Use `rediss://` URLs in production and ensure CA validation.
- `watermill` - add `WatermillStreamCodec` and `AutoDetectRedisStreamCodec::with_watermill()` for reading Go Watermill canonical Redis Stream entries.

## Wire format

`JsonCodec` is the default. It encodes each `Message` inside a `{"message":{...}}` envelope stored in the `"message"` field of each Stream entry. Existing Redis users keep this behavior unless they register another stream codec.

For Watermill-produced streams, enable the feature and register the codec per stream:

```toml
[dependencies]
eventbus-redis = { version = "0.3.3", features = ["watermill"] }
```

```rust
use std::sync::Arc;
use eventbus_redis::{RedisBackend, WatermillStreamCodec};

# fn configure(backend: &RedisBackend) {
backend.set_stream_read_codec("mapset.mosaic", Arc::new(WatermillStreamCodec));
# }
```

Watermill canonical entries are decoded from the whole Redis field map:

```text
_watermill_message_uuid = raw UTF-8 string
metadata                 = msgpack map<string,string>
payload                  = raw bytes
```

`_watermill_message_uuid` becomes `Message.uid` and the fallback idempotency key, `metadata` becomes `Message.headers`, `payload` becomes `Message.payload` without base64 or JSON decoding, and the subscribed Redis stream name becomes `Message.topic`. Empty `metadata` fields are accepted as empty metadata. When writing with `WatermillStreamCodec`, typed `Message` fields such as `content_type`, `event_version`, and `idempotency_key` are copied into metadata unless an explicit header already exists.

For mixed streams where the read side should accept either eventbus JSON entries or Watermill entries, opt in per stream:

```rust
# use eventbus_redis::RedisBackend;
# fn configure(backend: &RedisBackend) {
backend.set_auto_detect_read_stream("mapset.mixed");
# }
```

Auto-detect is read-only. It tries matching codecs in order and can continue to later codecs if an earlier matching codec fails to decode. Writes still use the stream write codec, defaulting to the eventbus JSON `"message"` field.

## Opt-in Watermill metadata (since 0.3.1)

Enable `watermill` directly or `redis-watermill` through the facade. The
default JSON writer and `WatermillStreamCodec` keep their existing behavior.
Choose the new writer separately for each destination, including dead-letter
streams that need the same format.

```rust
use eventbus_redis::{RedisBackend, WatermillMetadataCodec};
use std::sync::Arc;

fn configure(backend: &RedisBackend) {
    backend.set_watermill_read_stream("events");
    backend.set_stream_write_codec("events", Arc::new(WatermillMetadataCodec));
}
```

| Message field | Key added when missing | Accepted aliases |
| --- | --- | --- |
| `kind` | `event_type` | `type`, `kind` |
| `source` | `producer` | `source` |
| `key` | `key` | `partition_key` |
| `content_type` | `content-type` | `content_type` |
| `event_version` | `event-version` | `event_version` |
| `idempotency_key` | `idempotency-key` | — |

Only nonempty typed values fill missing keys. Equal aliases keep their spelling.
Different values within a row, including a conflicting nonempty typed value,
fail validation before that entry reaches XADD. Other headers pass through,
including Go CQRS `name`. No CQRS name is inferred.

The reserved `_watermill_message_uuid` stays outside metadata. When this header
matches the message UID, the writer treats the message as forwarded and omits
the decoder defaults `watermill.message` and `watermill` for kind and source
unless explicitly present in headers. Changing the UID or removing the marker
makes those values explicit. The decoder still supplies a missing idempotency
key from the UUID. Decoding retains the existing alias precedence.

For distinct retry codecs, the new codec also checks the six fields after
decoding. Custom codecs inherit a permissive `retry_metadata_matches` hook.
The ignored `watermill_metadata_go_roundtrip` test requires Go 1.25+ and
`EVENTBUS_REDIS_URL`. It uses the official Go Redis Streams marshaller in
both directions.

## Go Watermill correlation IDs (since 0.3.2)

With the `watermill` feature, select `WatermillCorrelationCodec` for both
directions on each participating stream, including any dead-letter stream.
It keeps the six mappings above. Enabling the feature alone does not select it.

```rust
use eventbus_redis::{RedisBackend, WatermillCorrelationCodec};
use std::sync::Arc;

fn configure(backend: &RedisBackend) {
    let codec = Arc::new(WatermillCorrelationCodec);
    backend.set_stream_read_codec("orders", codec.clone());
    backend.set_stream_write_codec("orders", codec);
}
```

A nonempty `Message::correlation_uid` fills a missing `correlation_id`.
A different explicit header, even an empty one, fails validation before XADD.
An absent or empty typed ID leaves existing headers untouched. On read, a
nonempty header sets the typed ID and stays in the header map. No ID is
generated. Go consumers can read it with `middleware.MessageCorrelationID`.

The existing Watermill codecs only forward this header. When the new codec
participates in a cross-codec retry, a nonempty ID must survive in both the
header and the typed field. Check group and subscription overrides before
switching writers. The standard `traceparent`, `tracestate` and `baggage`
headers pass through unchanged. No `trace_uid` is inferred.

## Explicit event time and Go CQRS (since 0.3.3)

With `watermill` enabled, register `WatermillEventTimeCodec` for both reading
and writing on each participating stream, including the dead-letter stream.
It keeps the correlation codec behavior and adds support for the project
header `eventbus.occurred_at`. Set the business timestamp on a new message,
then call `WatermillEventTimeCodec::declare(&mut msg)?` before publishing.
The helper writes UTC RFC 3339 with up to nine fractional digits. Existing
values with equivalent offsets are retained. A conflicting instant fails
before XADD.

A missing header keeps the Redis entry time fallback. Re-encoding alone
never declares that fallback as business time. An invalid incoming header
is retained for diagnosis and uses the same fallback. Inspect it using
`WatermillEventTimeCodec::declared_time(&msg)` (absent, valid, or error).
Local invalid declarations are rejected. To allow retries, the writer passes
an invalid header through when the reserved UUID header matches the message
UID. This marker is a forwarding convention, not authenticated provenance.
Older readers retain the header but still derive the typed time from Redis.
Check group and subscription overrides before switching writers.

For Go CQRS, explicitly set `headers["name"]` to the name expected by the Go
marshaler. Keep `kind` independent. Match the topic and payload schema too.
See the [guide](https://mapseekai.github.io/eventbus-contract/docs/guides/watermill/)
and [Go EventProcessor fixture](https://github.com/mapseekai/eventbus-contract/blob/v0.3.3/crates/eventbus-redis/tests/watermill-go/cqrs.go) for a JSON round trip.

## Retry encoding

Retries use the active subscription, group or stream reader. For distinct
codecs the backend checks the encoded fields with that reader before XADD,
including the message ID, payload and retry headers. An incompatible explicit
stream writer fails the retry. If the default writer fails or produces an
incompatible entry, the backend tries the reader's own encoder for this entry
only. Read-only codecs cannot supply that fallback. Ordinary publishing and
codec registrations are unchanged. Use compatible readers across groups that
share a stream. A failed retry cannot undo an AutoOnReceive ACK.

AtMostOnce pre-ACK requires exactly one XACK result. Ordinary batched ACKs
remain idempotent. Monitor pending entries left by crashes before pre-ACK
and decide how to retire them before reusing a consumer group.

## Field sizes and timeouts

Publish and retry check the encoded field values before `XADD`. Each value and
the sum of all values must fit within 8 MiB. This includes metadata, headers,
JSON framing and base64 expansion. Reads and reclaims isolate malformed entries,
including non-UTF-8 field names, so other entries in the batch can be delivered.

The backend rejects read and reclaim durations that exceed Redis' signed 64-bit
millisecond range. Reads also require a representable runtime deadline.
A direct `RedisBackend::read_new` with a zero timeout is nonblocking. In contrast,
`StreamBusOptions` normalizes a zero block timeout to its default. A positive sub-millisecond blocking read
uses `BLOCK 1` to avoid waiting indefinitely.

## Connection / TLS / auth

`RedisBackend::from_client(client).await` and `stream_bus_from_client(client, options).await`
create a reconnecting command connection and lazily open a dedicated blocking-read connection for each
`(stream, group, consumer)`. Idle readers cannot hold up publishing, ACKs, or other consumers.
The client selects the URL, database, TLS and authentication settings.
Commands interrupted by a disconnect return an error; subsequent calls use the reconnected
transport. Failed publishes are not automatically replayed because the server may already
have appended them. Application retries still require idempotent consumers.

`RedisBackend::new(connection)`, `with_codec(connection, codec)` and
`stream_bus_from_connection` remain available. Since a cloned `MultiplexedConnection`
shares its socket, these constructors use nonblocking reads with a 10 ms polling interval.
For a custom command connection or codec, use `.with_read_client(client)` to enable
dedicated readers; the client must address the same Redis server and database.
Externally supplied command connections are not automatically reconnected; use the client
constructor when the backend should own connection recovery.

Subscription close, abort and task exit release its read connection, reclaim cursor and
subscription-specific codec registration. Stream/group codec registrations persist.
`remove_subscription_read_codec(stream, group, consumer)` explicitly removes an override
and restores normal codec fallback. Re-register subscription overrides before reusing a
consumer name after closing it.

`close()` and `abort()` wait for backend cleanup. Finish them before shutting down
the Tokio runtime; asynchronous cleanup cannot run after the runtime has stopped.

The crate does not require, default to, or downgrade TLS.

## Delivery state

`attempt` combines the envelope's retry count with the current entry's Redis PEL delivery
count. Reclaiming an unacknowledged entry therefore consumes another attempt, including
across consumer/backend restarts. `first_received` is stored in a per-stream/group Redis
hash; `last_received` comes from the PEL idle time and Redis server clock.

The metadata key is `eventbus:received:<stream-byte-length>:<stream>:<group-byte-length>:<group>`.
This namespace is reserved for the backend. ACK removes the corresponding metadata in the
same Lua script; reclaim also removes metadata for pending entries deleted from the stream
(Redis 7+). If an administrator deletes a whole stream or consumer group externally, they
must also delete its metadata hash. Do not give the hash a shorter lifetime than pending entries.

Redis does not retain the first-delivery timestamp itself. For legacy pending entries, or a
crash between delivery and the first metadata write, the first receipt available to this
backend is used as the initial timestamp; subsequent reclaims preserve it.

In addition to stream commands, Redis ACLs must allow scripting (`EVALSHA`, `SCRIPT LOAD`)
and the script commands `TIME`, `XPENDING`, `HSET`, `HSETNX`, `HGET`, and `HDEL` on the
metadata namespace. This backend uses a standalone `redis::Client`; it does not provide
Redis Cluster routing.

## Performance checks

Use a disposable Redis instance for the opt-in integration checks and round-trip benchmark:

```sh
EVENTBUS_REDIS_URL=redis://127.0.0.1:6379/ cargo test -p eventbus-redis --test connections -- --ignored
EVENTBUS_REDIS_URL=redis://127.0.0.1:6379/ cargo bench -p eventbus-redis --bench roundtrip
```

The benchmark measures publish-to-completed-ACK latency using the default subscription
and ACK settings. It deletes each acknowledged entry outside the timed interval, so stream
history does not grow with the number of iterations. It measures latency, not maximum
concurrent throughput.

## License

MIT
