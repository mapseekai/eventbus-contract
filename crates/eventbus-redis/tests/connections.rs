//! Run against a disposable Redis: EVENTBUS_REDIS_URL=redis://127.0.0.1:6379/
//! cargo test -p eventbus-redis --test connections -- --ignored

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use eventbus_core::stream::{FetchedEntry, StreamBackend, StreamBus, StreamBusOptions};
use eventbus_core::{
    BoxFuture, ConsumerGroup, ConsumerName, DeliveryHandle, EventBusError, Handler, Headers,
    Message, SubscriptionConfig, Topic,
};
use eventbus_redis::RedisBackend;
use tokio::time::{sleep, timeout};

fn client() -> redis::Client {
    redis::Client::open(
        std::env::var("EVENTBUS_REDIS_URL").expect("set EVENTBUS_REDIS_URL to a disposable Redis"),
    )
    .unwrap()
}

fn stream() -> String {
    static NEXT_STREAM: AtomicU64 = AtomicU64::new(0);
    format!(
        "eventbus-test-{}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT_STREAM.fetch_add(1, Ordering::Relaxed)
    )
}

fn message(stream: &str) -> Message {
    Message {
        uid: "one".into(),
        topic: Topic::new(stream).unwrap(),
        key: String::new(),
        kind: "test".into(),
        source: "test".into(),
        occurred_at: chrono::Utc::now(),
        headers: Headers::new(),
        payload: bytes::Bytes::from_static(b"{}"),
        content_type: None,
        event_version: None,
        idempotency_key: None,
        expires_at: None,
        trace_uid: None,
        correlation_uid: None,
    }
}

fn decoded(entry: FetchedEntry) -> eventbus_core::stream::ClaimedMessage {
    match entry {
        FetchedEntry::Decoded(message) => message,
        FetchedEntry::Malformed { error, .. } => panic!("unexpected malformed entry: {error}"),
    }
}

fn metadata_key(stream: &str, group: &str) -> String {
    format!(
        "eventbus:received:{}:{stream}:{}:{group}",
        stream.len(),
        group.len()
    )
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn large_ack_batch_clears_pending_entries_and_receipt_metadata() {
    let stream = stream();
    let backend = RedisBackend::from_client(client()).await.unwrap();
    backend.create_group(&stream, "group", "0").await.unwrap();
    let mut ids = Vec::new();
    for _ in 0..2501 {
        ids.push(backend.publish(&stream, message(&stream)).await.unwrap());
    }
    let entries = backend
        .read_new(&stream, "group", "worker", ids.len(), Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(entries.len(), ids.len());
    assert!(entries
        .into_iter()
        .all(|entry| decoded(entry).state.attempt == 1));

    backend.ack_many(&stream, "group", &ids).await.unwrap();
    let mut conn = client().get_multiplexed_async_connection().await.unwrap();
    let pending: Vec<(String, String, u64, u64)> = redis::cmd("XPENDING")
        .arg(&stream)
        .arg("group")
        .arg("-")
        .arg("+")
        .arg(ids.len())
        .query_async(&mut conn)
        .await
        .unwrap();
    assert!(pending.is_empty());
    let exists: usize = redis::cmd("EXISTS")
        .arg(metadata_key(&stream, "group"))
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(exists, 0);
    redis::cmd("DEL")
        .arg(&stream)
        .query_async::<usize>(&mut conn)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn reclaim_state_survives_backend_recreation_and_ack_cleans_metadata() {
    let stream = stream();
    let backend = RedisBackend::from_client(client()).await.unwrap();
    backend.create_group(&stream, "group", "0").await.unwrap();
    let mut msg = message(&stream);
    msg.headers
        .insert(eventbus_core::HEADER_RETRY_ATTEMPT.into(), "3".into());
    let id = backend.publish(&stream, msg).await.unwrap();
    let first = decoded(
        backend
            .read_new(&stream, "group", "first", 1, Duration::ZERO)
            .await
            .unwrap()
            .remove(0),
    );
    assert_eq!(first.state.attempt, 4);
    backend.forget_consumer(&stream, "group", "first").await;
    drop(backend);

    let backend = RedisBackend::from_client(client()).await.unwrap();
    for attempt in [5, 6] {
        let reclaimed = decoded(
            backend
                .reclaim_idle(&stream, "group", "second", Duration::ZERO, 1)
                .await
                .unwrap()
                .remove(0),
        );
        assert_eq!(reclaimed.id, id);
        assert_eq!(reclaimed.state.attempt, attempt);
        assert_eq!(reclaimed.state.first_received, first.state.first_received);
        assert!(reclaimed.state.last_received >= first.state.last_received);
        assert!(reclaimed.state.redelivered);
    }
    backend
        .create_group(&stream, "independent", "0")
        .await
        .unwrap();
    let other = decoded(
        backend
            .read_new(&stream, "independent", "third", 1, Duration::ZERO)
            .await
            .unwrap()
            .remove(0),
    );
    assert_eq!(
        other.state.attempt, 4,
        "PEL delivery counts belong to each group"
    );

    backend
        .ack_many(&stream, "group", &[id.clone(), id.clone()])
        .await
        .unwrap();
    let mut conn = client().get_multiplexed_async_connection().await.unwrap();
    let count: usize = redis::cmd("EXISTS")
        .arg(metadata_key(&stream, "group"))
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        count, 0,
        "ACK must remove the last metadata field and its hash"
    );
    let count: usize = redis::cmd("EXISTS")
        .arg(metadata_key(&stream, "independent"))
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(count, 1, "ACK must not erase another group's first receipt");
    backend.ack(&stream, "independent", &id).await.unwrap();
    redis::cmd("DEL")
        .arg(&stream)
        .query_async::<usize>(&mut conn)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn overflowing_retry_entry_is_isolated_and_reclaim_checks_combined_attempts() {
    let stream = stream();
    let backend = RedisBackend::from_client(client()).await.unwrap();
    backend.create_group(&stream, "group", "0").await.unwrap();
    let cases = [
        (None, Some(1)),
        (Some("2"), Some(3)),
        (Some("4294967294"), Some(u32::MAX)),
        (Some("4294967295"), None),
        (Some("4294967296"), None),
        (Some("99999999999999999999999999999999999999999999"), None),
        (Some("42949672960x"), Some(1)),
        (Some("abc"), Some(1)),
    ];
    let mut expected = std::collections::HashMap::new();
    for (value, count) in cases {
        let mut msg = message(&stream);
        if let Some(value) = value {
            msg.headers
                .insert(eventbus_core::HEADER_RETRY_ATTEMPT.into(), value.into());
        }
        let id = backend.publish(&stream, msg).await.unwrap();
        expected.insert(id, count);
    }

    for reclaim in [false, true] {
        let entries = if reclaim {
            backend
                .reclaim_idle(&stream, "group", "second", Duration::ZERO, cases.len())
                .await
                .unwrap()
        } else {
            backend
                .read_new(&stream, "group", "first", cases.len(), Duration::ZERO)
                .await
                .unwrap()
        };
        let mut remaining = expected.clone();
        for entry in entries {
            let (id, actual) = match entry {
                FetchedEntry::Decoded(msg) => (msg.id, Some(msg.state.attempt)),
                FetchedEntry::Malformed { id, error } => {
                    assert!(matches!(error, EventBusError::Serialization(_)));
                    (id, None)
                }
            };
            let initial = remaining.remove(&id).expect("unexpected entry");
            let count = if reclaim {
                initial.and_then(|n| n.checked_add(1))
            } else {
                initial
            };
            assert_eq!(actual, count, "id={id}, reclaim={reclaim}");
            if reclaim {
                backend.ack(&stream, "group", &id).await.unwrap();
            }
        }
        assert!(remaining.is_empty());
    }
    let mut conn = client().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("DEL")
        .arg(&stream)
        .query_async::<usize>(&mut conn)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn reclaim_cleans_metadata_for_entries_deleted_while_pending() {
    let stream = stream();
    let backend = RedisBackend::from_client(client()).await.unwrap();
    backend.create_group(&stream, "group", "0").await.unwrap();
    let id = backend.publish(&stream, message(&stream)).await.unwrap();
    backend
        .read_new(&stream, "group", "first", 1, Duration::ZERO)
        .await
        .unwrap();
    let mut conn = client().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("XDEL")
        .arg(&stream)
        .arg(id)
        .query_async::<usize>(&mut conn)
        .await
        .unwrap();
    assert!(backend
        .reclaim_idle(&stream, "group", "second", Duration::ZERO, 1)
        .await
        .unwrap()
        .is_empty());
    let exists: usize = redis::cmd("EXISTS")
        .arg(metadata_key(&stream, "group"))
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(exists, 0);
    redis::cmd("DEL")
        .arg(&stream)
        .query_async::<usize>(&mut conn)
        .await
        .unwrap();
}

struct Ack;

impl Handler for Ack {
    fn handle(
        &self,
        delivery: Box<dyn DeliveryHandle>,
    ) -> BoxFuture<'_, Result<(), EventBusError>> {
        Box::pin(async move { delivery.ack().await })
    }
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn subscription_abort_releases_consumer_state() {
    for warm_reader in [false, true] {
        let backend = Arc::new(RedisBackend::from_client(client()).await.unwrap());
        let stream = stream();
        let codec: Arc<dyn eventbus_redis::RedisStreamCodec> =
            Arc::new(eventbus_redis::EnvelopeStreamCodec::default());
        backend.set_subscription_read_codec(&stream, "group", "worker", Arc::clone(&codec));
        let bus = StreamBus::new(Arc::clone(&backend), StreamBusOptions::default()).unwrap();
        let config = SubscriptionConfig::builder(
            Topic::new(&stream).unwrap(),
            ConsumerGroup::new("group").unwrap(),
        )
        .consumer_name(ConsumerName::new("worker").unwrap())
        .build()
        .unwrap();
        let sub = bus.subscribe(config, Ack).await.unwrap();
        if warm_reader {
            sleep(Duration::from_millis(100)).await;
        }
        sub.abort().await.unwrap();
        let mut cleanup = client().get_multiplexed_async_connection().await.unwrap();
        redis::cmd("DEL")
            .arg(&stream)
            .query_async::<usize>(&mut cleanup)
            .await
            .unwrap();
        assert_eq!(
            Arc::strong_count(&codec),
            1,
            "abort retained consumer resources (warm={warm_reader})"
        );
    }
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn subscription_close_releases_consumer_state() {
    let backend = Arc::new(RedisBackend::from_client(client()).await.unwrap());
    let stream = stream();
    let codec: Arc<dyn eventbus_redis::RedisStreamCodec> =
        Arc::new(eventbus_redis::EnvelopeStreamCodec::default());
    backend.set_subscription_read_codec(&stream, "group", "worker", Arc::clone(&codec));
    let bus = StreamBus::new(Arc::clone(&backend), StreamBusOptions::default()).unwrap();
    let config = SubscriptionConfig::builder(
        Topic::new(&stream).unwrap(),
        ConsumerGroup::new("group").unwrap(),
    )
    .consumer_name(ConsumerName::new("worker").unwrap())
    .build()
    .unwrap();
    let sub = bus.subscribe(config, Ack).await.unwrap();
    sleep(Duration::from_millis(100)).await;
    sub.close().await.unwrap();
    let mut cleanup = client().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("DEL")
        .arg(&stream)
        .query_async::<usize>(&mut cleanup)
        .await
        .unwrap();
    assert_eq!(Arc::strong_count(&codec), 1);
}

struct PanicHandler;

impl Handler for PanicHandler {
    fn handle(
        &self,
        _delivery: Box<dyn DeliveryHandle>,
    ) -> BoxFuture<'_, Result<(), EventBusError>> {
        Box::pin(async { panic!("intentional handler panic") })
    }
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn observer_panic_releases_state_before_close_is_called() {
    struct PanicObserver;
    impl eventbus_core::ErrorObserver for PanicObserver {
        fn on_error(&self, _scope: eventbus_core::ErrorScope, _error: &EventBusError) {}

        fn on_panic(&self, _scope: eventbus_core::ErrorScope, _details: &str) {
            panic!("intentional observer panic");
        }
    }

    let backend = Arc::new(RedisBackend::from_client(client()).await.unwrap());
    let stream = stream();
    let codec: Arc<dyn eventbus_redis::RedisStreamCodec> =
        Arc::new(eventbus_redis::EnvelopeStreamCodec::default());
    backend.set_subscription_read_codec(&stream, "group", "worker", Arc::clone(&codec));
    let bus = StreamBus::new(
        Arc::clone(&backend),
        StreamBusOptions::new()
            .with_block_timeout(Duration::from_millis(10))
            .with_error_observer(Arc::new(PanicObserver)),
    )
    .unwrap();
    let config = SubscriptionConfig::builder(
        Topic::new(&stream).unwrap(),
        ConsumerGroup::new("group").unwrap(),
    )
    .consumer_name(ConsumerName::new("worker").unwrap())
    .max_in_flight(2)
    .build()
    .unwrap();
    let sub = bus.subscribe(config, PanicHandler).await.unwrap();
    backend.publish(&stream, message(&stream)).await.unwrap();
    let released = timeout(Duration::from_secs(2), async {
        while Arc::strong_count(&codec) != 1 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let result = sub.close().await;
    let mut cleanup = client().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("DEL")
        .arg(&stream)
        .query_async::<usize>(&mut cleanup)
        .await
        .unwrap();
    released.expect("error exit must release resources without waiting for close");
    assert!(result.is_err(), "close must still report the panic");
}

async fn assert_reads_do_not_block_commands(backend: RedisBackend) {
    let backend = Arc::new(backend);
    let empty_stream = stream();
    let output_stream = stream();
    backend
        .create_group(&empty_stream, "group", "0")
        .await
        .unwrap();
    backend
        .create_group(&output_stream, "group", "0")
        .await
        .unwrap();
    let id = backend
        .publish(&output_stream, message(&output_stream))
        .await
        .unwrap();
    let initial = backend
        .read_new(&output_stream, "group", "worker", 1, Duration::ZERO)
        .await
        .unwrap();
    assert!(matches!(&initial[0], FetchedEntry::Decoded(_)));

    let reader = tokio::spawn({
        let backend = Arc::clone(&backend);
        let empty_stream = empty_stream.clone();
        async move {
            backend
                .read_new(&empty_stream, "group", "idle", 1, Duration::from_secs(3))
                .await
        }
    });
    sleep(Duration::from_millis(100)).await;
    let ack = timeout(
        Duration::from_millis(400),
        backend.ack(&output_stream, "group", &id),
    )
    .await;
    let publish = timeout(
        Duration::from_millis(400),
        backend.publish(&output_stream, message(&output_stream)),
    )
    .await;
    reader.abort();
    let _ = reader.await;
    backend
        .forget_consumer(&empty_stream, "group", "idle")
        .await;

    let mut cleanup = client().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("DEL")
        .arg(&[empty_stream, output_stream])
        .query_async::<usize>(&mut cleanup)
        .await
        .unwrap();
    assert!(ack.is_ok(), "an idle reader blocked ACK");
    ack.unwrap().unwrap();
    assert!(publish.is_ok(), "an idle reader blocked publish");
    publish.unwrap().unwrap();
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn shared_connection_constructor_does_not_block_publish_or_ack() {
    let connection = client().get_multiplexed_async_connection().await.unwrap();
    assert_reads_do_not_block_commands(RedisBackend::new(connection)).await;
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn forgetting_consumer_releases_its_registered_codec() {
    let backend = RedisBackend::new(client().get_multiplexed_async_connection().await.unwrap());
    let codec: Arc<dyn eventbus_redis::RedisStreamCodec> =
        Arc::new(eventbus_redis::EnvelopeStreamCodec::default());
    backend.set_subscription_read_codec("stream", "group", "consumer", Arc::clone(&codec));
    assert_eq!(Arc::strong_count(&codec), 2);
    backend.forget_consumer("stream", "group", "consumer").await;
    assert_eq!(
        Arc::strong_count(&codec),
        1,
        "closed consumers must not retain codecs"
    );
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn client_constructor_does_not_block_publish_or_ack() {
    assert_reads_do_not_block_commands(RedisBackend::from_client(client()).await.unwrap()).await;
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn blocking_readers_are_isolated_between_consumers() {
    let backend = Arc::new(RedisBackend::from_client(client()).await.unwrap());
    let empty = stream();
    let ready = stream();
    backend.create_group(&empty, "group", "0").await.unwrap();
    backend.create_group(&ready, "group", "0").await.unwrap();
    backend.publish(&ready, message(&ready)).await.unwrap();
    let reader = tokio::spawn({
        let backend = Arc::clone(&backend);
        let empty = empty.clone();
        async move {
            backend
                .read_new(&empty, "group", "idle", 1, Duration::from_secs(3))
                .await
        }
    });
    sleep(Duration::from_millis(100)).await;
    let received = timeout(
        Duration::from_millis(400),
        backend.read_new(&ready, "group", "busy", 1, Duration::from_secs(3)),
    )
    .await;
    reader.abort();
    let _ = reader.await;
    backend.forget_consumer(&empty, "group", "idle").await;
    backend.forget_consumer(&ready, "group", "busy").await;
    let mut cleanup = client().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("DEL")
        .arg(&[empty, ready])
        .query_async::<usize>(&mut cleanup)
        .await
        .unwrap();
    assert_eq!(
        received
            .expect("idle consumer blocked another reader")
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn zero_timeout_read_returns_immediately_on_an_empty_stream() {
    let backend = RedisBackend::from_client(client()).await.unwrap();
    let stream = stream();
    backend.create_group(&stream, "group", "0").await.unwrap();
    let result = timeout(
        Duration::from_millis(400),
        backend.read_new(&stream, "group", "worker", 1, Duration::ZERO),
    )
    .await;
    backend.forget_consumer(&stream, "group", "worker").await;
    let mut cleanup = client().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("DEL")
        .arg(&stream)
        .query_async::<usize>(&mut cleanup)
        .await
        .unwrap();
    assert!(result
        .expect("zero duration must not turn into BLOCK 0")
        .unwrap()
        .is_empty());
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn regression_binary_field_names_do_not_block_read_or_reclaim() {
    for protocol in [redis::ProtocolVersion::RESP2, redis::ProtocolVersion::RESP3] {
        let info = client().get_connection_info().clone();
        let settings = info.redis_settings().clone().set_protocol(protocol);
        let client = redis::Client::open(info.set_redis_settings(settings)).unwrap();
        let backend = RedisBackend::from_client(client.clone()).await.unwrap();
        let stream = stream();
        backend.create_group(&stream, "group", "0").await.unwrap();
        let mut conn = client.get_multiplexed_async_connection().await.unwrap();
        let bad_id: String = redis::cmd("XADD")
            .arg(&stream)
            .arg("*")
            .arg(&[0xff_u8][..])
            .arg("binary field name")
            .query_async(&mut conn)
            .await
            .unwrap();
        let good_id = backend.publish(&stream, message(&stream)).await.unwrap();
        let entries = backend
            .read_new(&stream, "group", "first", 2, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(entries.len(), 2);
        assert!(matches!(&entries[0], FetchedEntry::Malformed { id, .. } if id == &bad_id));
        assert!(matches!(&entries[1], FetchedEntry::Decoded(entry) if entry.id == good_id));

        let entries = backend
            .reclaim_idle(&stream, "group", "second", Duration::ZERO, 2)
            .await
            .unwrap();
        assert_eq!(entries.len(), 2);
        assert!(matches!(&entries[0], FetchedEntry::Malformed { id, .. } if id == &bad_id));
        assert!(matches!(&entries[1], FetchedEntry::Decoded(entry)
            if entry.id == good_id && entry.state.redelivered && entry.state.attempt == 2));
        backend
            .ack_many(&stream, "group", &[bad_id, good_id])
            .await
            .unwrap();
        assert!(backend
            .reclaim_idle(&stream, "group", "second", Duration::ZERO, 2)
            .await
            .unwrap()
            .is_empty());
        assert!(backend
            .read_new(&stream, "group", "first", 1, Duration::ZERO)
            .await
            .unwrap()
            .is_empty());
        backend.forget_consumer(&stream, "group", "first").await;
        redis::cmd("DEL")
            .arg(&stream)
            .arg(metadata_key(&stream, "group"))
            .query_async::<usize>(&mut conn)
            .await
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn regression_oversized_encoded_headers_are_rejected_before_xadd() {
    let backend = Arc::new(RedisBackend::from_client(client()).await.unwrap());
    let stream = stream();
    backend.create_group(&stream, "group", "0").await.unwrap();
    let bus = StreamBus::new(Arc::clone(&backend), StreamBusOptions::default()).unwrap();
    let mut oversized = message(&stream);
    oversized
        .headers
        .insert("large".into(), "x".repeat(8 * 1024 * 1024));
    let error = bus
        .publish(oversized, eventbus_core::PublishOptions::default())
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("MAX_RAW_PAYLOAD_BYTES"),
        "{error}"
    );
    let mut conn = client().get_multiplexed_async_connection().await.unwrap();
    let count: usize = redis::cmd("XLEN")
        .arg(&stream)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        count, 0,
        "rejected publish must not append an unreadable entry"
    );

    let mut healthy = message(&stream);
    healthy.headers.insert("small".into(), "x".repeat(1024));
    bus.publish(healthy, eventbus_core::PublishOptions::default())
        .await
        .unwrap();
    let entries = backend
        .read_new(&stream, "group", "worker", 1, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    let entry = decoded(entries.into_iter().next().unwrap());
    assert_eq!(entry.message.headers["small"].len(), 1024);
    backend.ack(&stream, "group", &entry.id).await.unwrap();
    backend.forget_consumer(&stream, "group", "worker").await;
    redis::cmd("DEL")
        .arg(&stream)
        .arg(metadata_key(&stream, "group"))
        .query_async::<usize>(&mut conn)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn regression_duration_bounds_fail_before_delivery_side_effects() {
    let backend = RedisBackend::from_client(client()).await.unwrap();
    let stream = stream();
    backend.create_group(&stream, "group", "0").await.unwrap();
    let original = backend.publish(&stream, message(&stream)).await.unwrap();
    let wrapped = Duration::from_millis(u64::MAX) + Duration::from_millis(1);
    for invalid in [Duration::MAX, wrapped] {
        let result = backend
            .read_new(&stream, "group", "invalid", 1, invalid)
            .await;
        assert!(
            matches!(result, Err(EventBusError::Validation(_))),
            "{result:?}"
        );
    }
    let mut conn = client().get_multiplexed_async_connection().await.unwrap();
    let pending: redis::Value = redis::cmd("XPENDING")
        .arg(&stream)
        .arg("group")
        .query_async(&mut conn)
        .await
        .unwrap();
    assert!(
        matches!(pending, redis::Value::Array(items) if items.first() == Some(&redis::Value::Int(0)))
    );

    let entries = backend
        .read_new(&stream, "group", "normal", 1, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(decoded(entries.into_iter().next().unwrap()).id, original);
    for invalid in [Duration::MAX, wrapped] {
        let result = backend
            .reclaim_idle(&stream, "group", "invalid", invalid, 1)
            .await;
        assert!(
            matches!(result, Err(EventBusError::Validation(_))),
            "{result:?}"
        );
    }
    let pending: Vec<(String, String, u64, u64)> = redis::cmd("XPENDING")
        .arg(&stream)
        .arg("group")
        .arg("-")
        .arg("+")
        .arg(1)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].0, original);
    assert_eq!(pending[0].1, "normal");
    assert_eq!(
        pending[0].3, 1,
        "invalid reclaim must not increment delivery count"
    );
    assert!(backend
        .reclaim_idle(&stream, "group", "other", Duration::from_secs(3600), 1)
        .await
        .unwrap()
        .is_empty());

    for duration in [
        Duration::ZERO,
        Duration::from_nanos(1),
        Duration::from_millis(2),
    ] {
        let entries = timeout(
            Duration::from_secs(3),
            backend.read_new(&stream, "group", "normal", 1, duration),
        )
        .await
        .expect("zero or sub-millisecond timeout must not issue BLOCK 0")
        .unwrap();
        assert!(entries.is_empty());
    }
    backend.ack(&stream, "group", &original).await.unwrap();
    backend.forget_consumer(&stream, "group", "normal").await;
    redis::cmd("DEL")
        .arg(&stream)
        .arg(metadata_key(&stream, "group"))
        .query_async::<usize>(&mut conn)
        .await
        .unwrap();
}

#[cfg(feature = "watermill")]
struct PrefixedJson;

#[cfg(feature = "watermill")]
impl eventbus_core::Codec for PrefixedJson {
    fn name(&self) -> &str {
        "custom-json"
    }

    fn encode(&self, message: &Message) -> Result<Vec<u8>, EventBusError> {
        let mut encoded = b"custom:".to_vec();
        encoded.extend(eventbus_redis::JsonCodec.encode(message)?);
        Ok(encoded)
    }

    fn decode(&self, bytes: &[u8]) -> Result<Message, EventBusError> {
        let json = bytes
            .strip_prefix(b"custom:")
            .ok_or_else(|| EventBusError::Serialization("missing custom prefix".into()))?;
        eventbus_redis::JsonCodec.decode(json)
    }
}

#[cfg(feature = "watermill")]
struct RetryOnce {
    calls: AtomicU64,
    outcomes: tokio::sync::mpsc::UnboundedSender<Result<(), String>>,
}

#[cfg(feature = "watermill")]
impl Handler for RetryOnce {
    fn handle(
        &self,
        delivery: Box<dyn DeliveryHandle>,
    ) -> BoxFuture<'_, Result<(), EventBusError>> {
        Box::pin(async move {
            let result = if self.calls.fetch_add(1, Ordering::Relaxed) == 0 {
                delivery
                    .retry(Box::new(std::io::Error::other("retry probe")))
                    .await
            } else {
                assert_eq!(
                    delivery.message().headers[eventbus_core::HEADER_RETRY_ATTEMPT],
                    "1"
                );
                assert_eq!(
                    delivery.message().headers[eventbus_core::HEADER_RETRY_REASON],
                    "retry probe"
                );
                delivery.ack().await
            };
            self.outcomes
                .send(result.map_err(|error| error.to_string()))
                .unwrap();
            Ok(())
        })
    }
}

#[cfg(feature = "watermill")]
#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn regression_watermill_retry_preserves_independent_publish_writers() {
    use eventbus_core::Codec;
    use eventbus_redis::{
        EncodeContext, EnvelopeStreamCodec, RedisStreamCodec, WatermillStreamCodec,
    };

    // Cover the default fallback, constructor-provided custom fallback, and
    // explicit incompatible/compatible stream writers through Delivery::retry.
    for writer_mode in [
        "default",
        "custom-fallback",
        "custom-stream",
        "watermill-stream",
        "metadata-stream",
    ] {
        let client = client();
        let backend = if writer_mode == "custom-fallback" {
            RedisBackend::with_codec(
                client.get_multiplexed_async_connection().await.unwrap(),
                Arc::new(PrefixedJson),
            )
            .with_read_client(client.clone())
        } else {
            RedisBackend::from_client(client.clone()).await.unwrap()
        };
        let backend = Arc::new(backend);
        let stream = stream();
        backend.set_watermill_read_stream(&stream);
        if writer_mode == "custom-stream" {
            backend.set_stream_write_codec(
                &stream,
                Arc::new(EnvelopeStreamCodec::from_core_codec(Arc::new(PrefixedJson))),
            );
        } else if writer_mode == "watermill-stream" {
            backend.set_stream_write_codec(&stream, Arc::new(WatermillStreamCodec));
        } else if writer_mode == "metadata-stream" {
            backend
                .set_stream_write_codec(&stream, Arc::new(eventbus_redis::WatermillMetadataCodec));
        }
        let bus = StreamBus::new(
            Arc::clone(&backend),
            StreamBusOptions::new()
                .with_block_timeout(Duration::from_millis(10))
                .with_claim_idle_timeout(Duration::from_secs(60)),
        )
        .unwrap();
        let config = SubscriptionConfig::builder(
            Topic::new(&stream).unwrap(),
            ConsumerGroup::new("group").unwrap(),
        )
        .consumer_name(ConsumerName::new("worker").unwrap())
        .ack_mode(eventbus_core::AckMode::Manual)
        .max_in_flight(1)
        .max_retry(1)
        .retry_backoff(Duration::from_millis(1))
        .build()
        .unwrap();
        let (outcomes, mut received) = tokio::sync::mpsc::unbounded_channel();
        let sub = bus
            .subscribe(
                config,
                RetryOnce {
                    calls: AtomicU64::new(0),
                    outcomes,
                },
            )
            .await
            .unwrap();
        let mut original = message(&stream);
        original.kind = "invoice.issued".into();
        original
            .headers
            .insert("name".into(), "events.InvoiceV2".into());
        original
            .headers
            .insert("event_type".into(), "invoice.issued".into());
        let mut conn = client.get_multiplexed_async_connection().await.unwrap();
        let mut add = redis::cmd("XADD");
        add.arg(&stream).arg("*");
        for (key, value) in WatermillStreamCodec
            .encode_fields(EncodeContext { stream: &stream }, &original)
            .unwrap()
        {
            add.arg(key).arg(value);
        }
        let original_id: String = add.query_async(&mut conn).await.unwrap();
        let first = timeout(Duration::from_secs(3), received.recv())
            .await
            .expect(writer_mode)
            .unwrap();
        let incompatible = writer_mode == "custom-stream";
        if incompatible {
            assert!(first.unwrap_err().contains("incompatible"));
        } else {
            first.unwrap();
            timeout(Duration::from_secs(3), received.recv())
                .await
                .expect(writer_mode)
                .unwrap()
                .unwrap();
        }
        sub.close().await.unwrap();
        let entries: redis::streams::StreamRangeReply = redis::cmd("XRANGE")
            .arg(&stream)
            .arg("-")
            .arg("+")
            .query_async(&mut conn)
            .await
            .unwrap();
        assert_eq!(
            entries.ids.len(),
            if incompatible { 1 } else { 2 },
            "{writer_mode}"
        );
        assert!(entries
            .ids
            .iter()
            .all(|entry| entry.map.contains_key("_watermill_message_uuid")));
        // Inspect the wire directly, including retries selected by the fallback writer.
        for entry in &entries.ids {
            let redis::Value::BulkString(bytes) = &entry.map["metadata"] else {
                panic!("missing Watermill metadata for {writer_mode}");
            };
            let headers: std::collections::HashMap<String, String> =
                rmp_serde::from_slice(bytes).unwrap();
            assert_eq!(headers["name"], "events.InvoiceV2", "{writer_mode}");
            assert_eq!(headers["event_type"], "invoice.issued", "{writer_mode}");
        }
        let pending: redis::Value = redis::cmd("XPENDING")
            .arg(&stream)
            .arg("group")
            .query_async(&mut conn)
            .await
            .unwrap();
        assert!(
            matches!(pending, redis::Value::Array(items) if items.first() == Some(&redis::Value::Int(i64::from(incompatible))))
        );
        if incompatible {
            backend.ack(&stream, "group", &original_id).await.unwrap();
        }

        let published = backend.publish(&stream, original.clone()).await.unwrap();
        let entry: redis::streams::StreamRangeReply = redis::cmd("XRANGE")
            .arg(&stream)
            .arg(&published)
            .arg(&published)
            .query_async(&mut conn)
            .await
            .unwrap();
        if matches!(writer_mode, "watermill-stream" | "metadata-stream") {
            assert!(entry.ids[0].map.contains_key("_watermill_message_uuid"));
        } else {
            let expected = if writer_mode.starts_with("custom") {
                PrefixedJson.encode(&original).unwrap()
            } else {
                eventbus_redis::JsonCodec.encode(&original).unwrap()
            };
            assert_eq!(
                entry.ids[0].map["message"],
                redis::Value::BulkString(expected),
                "{writer_mode}"
            );
        }
        redis::cmd("DEL")
            .arg(&stream)
            .arg(metadata_key(&stream, "group"))
            .query_async::<usize>(&mut conn)
            .await
            .unwrap();
    }
}

#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn strict_pre_ack_only_accepts_a_pending_id_once() {
    let backend = RedisBackend::from_client(client()).await.unwrap();
    let stream = stream();
    backend.create_group(&stream, "group", "0").await.unwrap();
    let id = backend.publish(&stream, message(&stream)).await.unwrap();
    let entries = backend
        .read_new(&stream, "group", "worker", 1, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    backend
        .ack_before_delivery(&stream, "group", &id)
        .await
        .unwrap();
    assert!(backend
        .ack_before_delivery(&stream, "group", &id)
        .await
        .is_err());
    backend.ack(&stream, "group", &id).await.unwrap();
    let mut conn = client().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("DEL")
        .arg(&stream)
        .arg(metadata_key(&stream, "group"))
        .query_async::<usize>(&mut conn)
        .await
        .unwrap();
}

#[cfg(feature = "watermill")]
async fn run_go(stream: &str, mode: &str) {
    // Keep the Redis connection driver running while Go builds the helper.
    let mut go = std::process::Command::new("go");
    go.current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/watermill-go"))
        .env("GOWORK", "off")
        .args(["run", "-mod=readonly", ".", stream])
        .arg(mode);
    let status = tokio::task::spawn_blocking(move || go.status())
        .await
        .expect("Go test worker panicked")
        .expect("Go is required for the Watermill interoperability test");
    assert!(status.success());
}

#[cfg(feature = "watermill")]
#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL and Go 1.25+"]
async fn watermill_event_time_go_cqrs_roundtrip() {
    cqrs_roundtrip("cqrs", "main.OrderCreated", "main.Receipt").await;
}

#[cfg(feature = "watermill")]
#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL and Go 1.25+"]
async fn watermill_custom_go_cqrs_roundtrip() {
    cqrs_roundtrip("cqrs-custom", "sales.created.v2", "sales.receipt.v2").await;
}

#[cfg(feature = "watermill")]
async fn cqrs_roundtrip(mode: &str, order_name: &str, receipt_name: &str) {
    use eventbus_redis::WatermillEventTimeCodec;

    let backend = RedisBackend::from_client(client()).await.unwrap();
    let stream = stream();
    backend.set_stream_read_codec(&stream, Arc::new(WatermillEventTimeCodec));
    backend.set_stream_write_codec(&stream, Arc::new(WatermillEventTimeCodec));
    let mut order = message(&stream);
    order.kind = "order.created".into();
    order.headers.insert("name".into(), order_name.into());
    order.correlation_uid = Some("request-7".into());
    order.occurred_at = "2024-01-02T03:04:05.123456789Z".parse().unwrap();
    WatermillEventTimeCodec::declare(&mut order).unwrap();
    order.payload = bytes::Bytes::from_static(br#"{"order_id":"order-42"}"#);
    let id = backend.publish(&stream, order).await.unwrap();
    backend.create_group(&stream, "rust", &id).await.unwrap();
    run_go(&stream, mode).await;
    let mut entries = backend
        .read_new(&stream, "rust", "worker", 2, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    let entry = decoded(entries.pop().unwrap());
    let receipt = &entry.message;
    assert_eq!(receipt.kind, "order.receipted");
    assert_eq!(receipt.headers["name"], receipt_name);
    assert_eq!(
        receipt.headers[WatermillEventTimeCodec::HEADER],
        "2024-01-02T11:04:06.987654321+08:00"
    );
    assert_eq!(
        receipt.occurred_at,
        "2024-01-02T03:04:06.987654321Z"
            .parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap()
    );
    assert_eq!(receipt.payload.as_ref(), br#"{"order_id":"order-42"}"#);
    backend.ack(&stream, "rust", &entry.id).await.unwrap();
    let mut conn = client().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("DEL")
        .arg(&stream)
        .query_async::<usize>(&mut conn)
        .await
        .unwrap();
}

// Go reads the raw Redis entry, checks the entire metadata map, and appends
// an independently constructed Watermill message using aliases.
#[cfg(feature = "watermill")]
#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL and Go 1.25+"]
async fn watermill_metadata_go_roundtrip() {
    go_roundtrip(false).await;
}

#[cfg(feature = "watermill")]
#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL and Go 1.25+"]
async fn watermill_correlation_go_roundtrip() {
    go_roundtrip(true).await;
}

#[cfg(feature = "watermill")]
async fn go_roundtrip(correlate: bool) {
    use eventbus_redis::{WatermillCorrelationCodec, WatermillMetadataCodec};
    let backend = RedisBackend::from_client(client()).await.unwrap();
    let stream = stream();
    if correlate {
        backend.set_stream_read_codec(&stream, Arc::new(WatermillCorrelationCodec));
        backend.set_stream_write_codec(&stream, Arc::new(WatermillCorrelationCodec));
    } else {
        backend.set_watermill_read_stream(&stream);
        backend.set_stream_write_codec(&stream, Arc::new(WatermillMetadataCodec));
    }
    let mut original = message(&stream);
    original.kind = "Invoice".into();
    original.source = "ledger".into();
    original.key = "acct-1".into();
    original.content_type = Some("application/octet-stream".into());
    original.event_version = Some("v2".into());
    original.idempotency_key = Some("op-1".into());
    original.headers.insert("tenant".into(), "租户".into());
    original.payload = bytes::Bytes::from_static(&[0, 255, 1]);
    if correlate {
        original
            .set_trace_context(&eventbus_core::TraceContext {
                correlation_uid: Some("rust-request".into()),
                trace_uid: Some("local-only".into()),
                trace_parent: Some(
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
                ),
                trace_state: Some("vendor=rust".into()),
                baggage: Some("tenant=acme,region=west".into()),
            })
            .unwrap();
    }
    let id = backend.publish(&stream, original).await.unwrap();
    backend.create_group(&stream, "group", &id).await.unwrap();

    run_go(&stream, if correlate { "correlation" } else { "metadata" }).await;
    let entries = backend
        .read_new(&stream, "group", "worker", 1, Duration::ZERO)
        .await
        .unwrap();
    let entry = decoded(entries.into_iter().next().unwrap());
    let msg = &entry.message;
    assert_eq!(msg.uid, "go-1");
    assert_eq!(msg.payload.as_ref(), &[255, 0, 2]);
    assert_eq!(msg.kind, "Receipt");
    assert_eq!(msg.source, "billing");
    assert_eq!(msg.key, "acct-2");
    assert_eq!(
        msg.content_type.as_deref(),
        Some("application/octet-stream")
    );
    assert_eq!(msg.event_version.as_deref(), Some("v3"));
    assert_eq!(msg.idempotency_key.as_deref(), Some("op-2"));
    if correlate {
        let ctx = msg.trace_context();
        assert_eq!(msg.headers["correlation_id"], "go-request");
        assert_eq!(ctx.correlation_uid.as_deref(), Some("go-request"));
        assert_eq!(
            ctx.trace_parent.as_deref(),
            Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
        );
        assert_eq!(ctx.trace_state.as_deref(), Some("vendor=go"));
        assert_eq!(ctx.baggage.as_deref(), Some("tenant=example,region=east"));
        assert!(ctx.trace_uid.is_none());
    }
    assert_eq!(msg.headers["name"], "go.Receipt");
    assert_eq!(msg.headers["tenant"], "租户");
    backend.ack(&stream, "group", &entry.id).await.unwrap();
    let mut conn = client().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("DEL")
        .arg(&stream)
        .query_async::<usize>(&mut conn)
        .await
        .unwrap();
}

#[cfg(feature = "watermill")]
#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn enhanced_batch_retry_and_dead_letter_preserve_metadata() {
    batch_retry_and_dead_letter(WireMode::Metadata).await;
}

#[cfg(feature = "watermill")]
#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn batch_retry_and_dead_letter_preserve_correlation_id() {
    batch_retry_and_dead_letter(WireMode::Correlation).await;
}

#[cfg(feature = "watermill")]
#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL"]
async fn batch_retry_and_dead_letter_preserve_event_time() {
    batch_retry_and_dead_letter(WireMode::EventTime).await;
}

#[cfg(feature = "watermill")]
enum WireMode {
    Metadata,
    Correlation,
    EventTime,
}

#[cfg(feature = "watermill")]
async fn batch_retry_and_dead_letter(mode: WireMode) {
    use eventbus_core::{PublishOptions, HEADER_DEAD_LETTER_REASON, HEADER_RETRY_ATTEMPT};
    use eventbus_redis::{
        WatermillCorrelationCodec, WatermillEventTimeCodec, WatermillMetadataCodec,
    };
    let correlate = !matches!(mode, WireMode::Metadata);
    let timed = matches!(mode, WireMode::EventTime);

    let backend = Arc::new(RedisBackend::from_client(client()).await.unwrap());
    let topic = stream();
    let dlq = format!("{topic}.dlq");
    for name in [&topic, &dlq] {
        if timed {
            backend.set_stream_read_codec(name, Arc::new(WatermillEventTimeCodec));
            backend.set_stream_write_codec(name, Arc::new(WatermillEventTimeCodec));
        } else if correlate {
            backend.set_stream_read_codec(name, Arc::new(WatermillCorrelationCodec));
            backend.set_stream_write_codec(name, Arc::new(WatermillCorrelationCodec));
        } else {
            backend.set_watermill_read_stream(name);
            backend.set_stream_write_codec(name, Arc::new(WatermillMetadataCodec));
        }
        backend.create_group(name, "audit", "0").await.unwrap();
    }
    let bus = StreamBus::new(
        backend.clone(),
        StreamBusOptions::new().with_block_timeout(Duration::from_millis(10)),
    )
    .unwrap();
    let (sub, mut rx) = retry_subscription(&bus, &topic, &dlq).await;
    let mut good = message(&topic);
    good.kind = "Invoice".into();
    good.headers
        .insert("name".into(), "billing.InvoiceV1".into());
    good.key = "account".into();
    good.source = "ledger".into();
    good.content_type = Some("application/json".into());
    good.event_version = Some("v1".into());
    good.idempotency_key = Some("op-1".into());
    good.correlation_uid = Some("request-7".into());
    good.headers.insert("baggage".into(), "tenant=acme".into());
    if timed {
        good.occurred_at = "2020-01-02T03:04:05.123456789Z".parse().unwrap();
        WatermillEventTimeCodec::declare(&mut good).unwrap();
    }
    let mut bad = good.clone();
    let conflict_key = if timed {
        WatermillEventTimeCodec::HEADER
    } else if correlate {
        "correlation_id"
    } else {
        "partition_key"
    };
    bad.headers.insert(conflict_key.into(), "conflict".into());
    let outcome = bus
        .publish_batch(vec![bad, good.clone()], PublishOptions::default())
        .await
        .unwrap();
    assert!(matches!(
        outcome.results[0],
        Err(EventBusError::Validation(_))
    ));
    assert!(outcome.results[1].is_ok());
    for _ in 0..2 {
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
    }
    sub.close().await.unwrap();
    for (name, count) in [(&topic, 2), (&dlq, 1)] {
        let entries = backend
            .read_new(name, "audit", "reader", 10, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(entries.len(), count);
        for (i, entry) in entries.into_iter().enumerate() {
            let entry = decoded(entry);
            let msg = &entry.message;
            assert_eq!(msg.kind, good.kind);
            assert_eq!(msg.headers["name"], "billing.InvoiceV1");
            assert_eq!(msg.headers["event_type"], "Invoice");
            assert_eq!(msg.key, good.key);
            assert_eq!(msg.source, good.source);
            assert_eq!(msg.content_type, good.content_type);
            assert_eq!(msg.event_version, good.event_version);
            assert_eq!(msg.idempotency_key, good.idempotency_key);
            if correlate {
                assert_eq!(msg.correlation_uid, good.correlation_uid);
                assert_eq!(msg.headers["correlation_id"], "request-7");
            } else {
                assert!(msg.correlation_uid.is_none());
                assert!(!msg.headers.contains_key("correlation_id"));
            }
            if timed {
                assert_eq!(msg.occurred_at, good.occurred_at);
                assert_eq!(
                    msg.headers[WatermillEventTimeCodec::HEADER],
                    good.headers[WatermillEventTimeCodec::HEADER]
                );
            }
            assert_eq!(msg.headers["baggage"], "tenant=acme");
            if i == 1 || name == &dlq {
                assert_eq!(msg.headers[HEADER_RETRY_ATTEMPT], "1");
            }
            if name == &dlq {
                assert_eq!(msg.headers[HEADER_DEAD_LETTER_REASON], "retry-me");
            }
            backend.ack(name, "audit", &entry.id).await.unwrap();
        }
    }
    let mut conn = client().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("DEL")
        .arg(&topic)
        .arg(&dlq)
        .arg(metadata_key(&topic, "processing"))
        .query_async::<usize>(&mut conn)
        .await
        .unwrap();
}

#[cfg(feature = "watermill")]
async fn retry_subscription(
    bus: &StreamBus<RedisBackend>,
    topic: &str,
    dlq: &str,
) -> (
    eventbus_core::stream::StreamSubscription,
    tokio::sync::mpsc::UnboundedReceiver<()>,
) {
    struct Retry(tokio::sync::mpsc::UnboundedSender<()>);
    impl Handler for Retry {
        fn handle(
            &self,
            delivery: Box<dyn DeliveryHandle>,
        ) -> BoxFuture<'_, Result<(), EventBusError>> {
            Box::pin(async move {
                delivery
                    .retry(Box::new(std::io::Error::other("retry-me")))
                    .await?;
                self.0.send(()).unwrap();
                Ok(())
            })
        }
    }
    let cfg = SubscriptionConfig::builder(
        Topic::new(topic).unwrap(),
        ConsumerGroup::new("processing").unwrap(),
    )
    .max_retry(1)
    .retry_backoff(Duration::from_millis(1))
    .dead_letter_topic(Topic::new(dlq).unwrap())
    .build()
    .unwrap();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let sub = bus.subscribe(cfg, Retry(tx)).await.unwrap();
    (sub, rx)
}

#[cfg(feature = "watermill")]
#[tokio::test]
#[ignore = "requires EVENTBUS_REDIS_URL and Go 1.25+"]
async fn watermill_go_time_headers_survive_retry_and_dead_letter() {
    use eventbus_redis::WatermillEventTimeCodec;

    let backend = Arc::new(RedisBackend::from_client(client()).await.unwrap());
    let topic = stream();
    let dlq = format!("{topic}.dlq");
    for name in [&topic, &dlq] {
        backend.set_stream_read_codec(name, Arc::new(WatermillEventTimeCodec));
        backend.set_stream_write_codec(name, Arc::new(WatermillEventTimeCodec));
    }
    let bus = StreamBus::new(
        backend,
        StreamBusOptions::new().with_block_timeout(Duration::from_millis(10)),
    )
    .unwrap();
    let (sub, mut rx) = retry_subscription(&bus, &topic, &dlq).await;
    run_go(&topic, "publish-times").await;
    // Each of three messages reaches the handler twice before dead lettering.
    for _ in 0..6 {
        timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
    }
    sub.close().await.unwrap();
    run_go(&topic, "verify-times").await;
    let mut conn = client().get_multiplexed_async_connection().await.unwrap();
    redis::cmd("DEL")
        .arg(&topic)
        .arg(&dlq)
        .arg(metadata_key(&topic, "processing"))
        .query_async::<usize>(&mut conn)
        .await
        .unwrap();
}
