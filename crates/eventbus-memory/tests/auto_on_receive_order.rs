//! Spec §6 #9 — `AckMode::AutoOnReceive` acks BEFORE the handler runs.
//!
//! In AutoOnReceive mode the bus pre-acks, then hands the delivery to the
//! handler. Even if the handler is still running (or panics), the message
//! is no longer in the consumer-group PEL. This test asserts the ordering
//! by observing `pending_count` while the handler is still asleep.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use eventbus_core::stream::{FetchedEntry, StreamBackend, StreamBus, StreamBusOptions};
use eventbus_core::{
    AckMode, BoxFuture, ConsumerGroup, ConsumerName, DeliveryGuarantee, DeliveryHandle,
    DeliveryState, EventBusError, Handler, Headers, Message, PublishOptions, SubscriptionConfig,
    Topic,
};
use eventbus_memory::MemoryStreamBackend;
use tokio::sync::{mpsc, Notify, Semaphore};
use tokio::time::{sleep, timeout};

struct GatedHandler {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

impl Handler for GatedHandler {
    fn handle(
        &self,
        _delivery: Box<dyn DeliveryHandle>,
    ) -> BoxFuture<'_, Result<(), EventBusError>> {
        let started = self.started.clone();
        let release = self.release.clone();
        Box::pin(async move {
            started.notify_one();
            release.notified().await;
            Ok(())
        })
    }
}

fn message(topic: &str, uid: &str) -> Message {
    Message {
        uid: uid.into(),
        topic: Topic::new(topic).expect("topic"),
        key: String::new(),
        kind: "test.message".into(),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_on_receive_acks_before_handler_completes() {
    let backend = Arc::new(MemoryStreamBackend::default());
    let bus = StreamBus::new(backend.clone(), StreamBusOptions::default()).expect("bus");

    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    let cfg = SubscriptionConfig::builder(
        Topic::new("evt.auto-receive").expect("topic"),
        ConsumerGroup::new("cg.auto-receive").expect("group"),
    )
    .consumer_name(ConsumerName::new("worker-1").expect("consumer name"))
    .ack_mode(AckMode::AutoOnReceive)
    .max_in_flight(1)
    .build()
    .expect("build subscription config");

    let sub = bus
        .subscribe(
            cfg,
            GatedHandler {
                started: started.clone(),
                release: release.clone(),
            },
        )
        .await
        .expect("subscribe");

    bus.publish(message("evt.auto-receive", "uid-1"), PublishOptions::new())
        .await
        .expect("publish");

    // Wait for the handler to enter (proves delivery happened).
    timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("handler should start");

    // Handler is parked; the pre-ack must already have run. Poll briefly to
    // tolerate the small async gap between pre_ack and handler start.
    let mut acked = false;
    for _ in 0..50 {
        if backend
            .pending_count("evt.auto-receive", "cg.auto-receive")
            .await
            == 0
        {
            acked = true;
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    assert!(
        acked,
        "AutoOnReceive must ack before the handler completes — pending_count never dropped to 0"
    );

    // Now release the handler and clean up.
    release.notify_one();
    sub.close().await.expect("close");
}

struct DelayedAckBackend {
    inner: MemoryStreamBackend,
    ack_started: mpsc::UnboundedSender<()>,
    ack_release: Semaphore,
    reads: mpsc::UnboundedSender<(String, Duration)>,
    reclaim_calls: AtomicUsize,
}

impl StreamBackend for DelayedAckBackend {
    async fn create_group(
        &self,
        stream: &str,
        group: &str,
        start: &str,
    ) -> Result<(), EventBusError> {
        self.inner.create_group(stream, group, start).await
    }

    async fn publish(&self, stream: &str, message: Message) -> Result<String, EventBusError> {
        self.inner.publish(stream, message).await
    }

    async fn reclaim_idle(
        &self,
        stream: &str,
        group: &str,
        consumer: &str,
        idle: Duration,
        count: usize,
    ) -> Result<Vec<FetchedEntry>, EventBusError> {
        self.reclaim_calls.fetch_add(1, Ordering::SeqCst);
        self.inner
            .reclaim_idle(stream, group, consumer, idle, count)
            .await
    }

    async fn read_new(
        &self,
        stream: &str,
        group: &str,
        consumer: &str,
        count: usize,
        wait: Duration,
    ) -> Result<Vec<FetchedEntry>, EventBusError> {
        self.reads.send((consumer.into(), wait)).unwrap();
        self.inner
            .read_new(stream, group, consumer, count, wait)
            .await
    }

    async fn ack(&self, stream: &str, group: &str, id: &str) -> Result<(), EventBusError> {
        self.ack_started.send(()).unwrap();
        self.ack_release
            .acquire()
            .await
            .map_err(|_| EventBusError::Internal("pre-ACK failed".into()))?
            .forget();
        self.inner.ack(stream, group, id).await
    }
}

struct CaptureDelivery(mpsc::UnboundedSender<String>);

impl Handler for CaptureDelivery {
    fn handle(
        &self,
        delivery: Box<dyn DeliveryHandle>,
    ) -> BoxFuture<'_, Result<(), EventBusError>> {
        Box::pin(async move {
            self.0.send(delivery.message().uid.clone()).unwrap();
            Ok(())
        })
    }
}

#[tokio::test]
async fn only_at_least_once_consumers_reclaim_another_consumers_delayed_pre_ack() {
    const READY: Duration = Duration::from_secs(2);
    let block = Duration::from_millis(40);
    for guarantee in [
        DeliveryGuarantee::AtMostOnce,
        DeliveryGuarantee::AtLeastOnce,
    ] {
        let (ack_started, mut acks) = mpsc::unbounded_channel();
        let (reads, mut read_calls) = mpsc::unbounded_channel();
        let backend = Arc::new(DelayedAckBackend {
            inner: MemoryStreamBackend::default(),
            ack_started,
            reads,
            ack_release: Semaphore::new(0),
            reclaim_calls: AtomicUsize::new(0),
        });
        let bus = StreamBus::new(
            Arc::clone(&backend),
            StreamBusOptions::new()
                .with_block_timeout(block)
                .with_claim_idle_timeout(Duration::from_millis(20))
                .with_reclaim_interval(Duration::from_millis(5))
                .with_ack_flush_interval(Duration::from_millis(120)),
        )
        .unwrap();
        let config = |consumer: &str| {
            SubscriptionConfig::builder(
                Topic::new("delayed-ack").unwrap(),
                ConsumerGroup::new("group").unwrap(),
            )
            .consumer_name(ConsumerName::new(consumer).unwrap())
            .guarantee(guarantee)
            .ack_mode(AckMode::AutoOnReceive)
            .build()
            .unwrap()
        };
        let (delivered, mut messages) = mpsc::unbounded_channel();
        let first = bus
            .subscribe(config("first"), CaptureDelivery(delivered.clone()))
            .await
            .unwrap();
        bus.publish(message("delayed-ack", "one"), PublishOptions::new())
            .await
            .unwrap();
        // The first pre-ACK is gated
        // inside the backend; start a competing consumer at that exact point.
        timeout(READY, acks.recv()).await.unwrap().unwrap();
        assert_eq!(backend.inner.pending_count("delayed-ack", "group").await, 1);
        let second = bus
            .subscribe(config("second"), CaptureDelivery(delivered))
            .await
            .unwrap();
        if guarantee == DeliveryGuarantee::AtMostOnce {
            // Observe two actual polls, including one after reclaim_interval.

            timeout(READY, async {
                let mut polls = 0;
                while polls < 2 {
                    let (consumer, wait) = read_calls.recv().await.unwrap();
                    if consumer == "second" {
                        assert!(!wait.is_zero());
                        polls += 1;
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(backend.reclaim_calls.load(Ordering::SeqCst), 0);
            assert!(messages.try_recv().is_err());
        } else {
            // The same setup must still recover idle entries for AtLeastOnce.
            timeout(READY, acks.recv()).await.unwrap().unwrap();
            assert!(backend.reclaim_calls.load(Ordering::SeqCst) > 0);
        }
        backend.ack_release.add_permits(2);
        timeout(READY, first.close()).await.unwrap().unwrap();
        timeout(READY, second.close()).await.unwrap().unwrap();
        let mut observed = Vec::new();
        while let Ok(uid) = messages.try_recv() {
            observed.push(uid);
        }
        let count = if guarantee == DeliveryGuarantee::AtMostOnce {
            1
        } else {
            2
        };
        assert_eq!(observed, vec!["one"; count]);
        assert_eq!(backend.inner.stream_len("delayed-ack").await, 1);
        assert_eq!(backend.inner.pending_count("delayed-ack", "group").await, 0);
    }
}

#[tokio::test]
async fn at_most_once_explicit_retry_is_rejected_without_republish_or_dead_letter() {
    struct TryRetry(mpsc::UnboundedSender<(DeliveryState, Result<(), EventBusError>)>);
    impl Handler for TryRetry {
        fn handle(
            &self,
            delivery: Box<dyn DeliveryHandle>,
        ) -> BoxFuture<'_, Result<(), EventBusError>> {
            Box::pin(async move {
                let state = delivery.state().await?;
                let result = delivery
                    .retry(Box::new(std::io::Error::other("try again")))
                    .await;
                self.0.send((state, result)).unwrap();
                Ok(())
            })
        }
    }

    let backend = Arc::new(MemoryStreamBackend::default());
    let bus = StreamBus::new(
        Arc::clone(&backend),
        StreamBusOptions::new().with_claim_idle_timeout(Duration::from_millis(20)),
    )
    .unwrap();
    let config = SubscriptionConfig::builder(
        Topic::new("no-retry").unwrap(),
        ConsumerGroup::new("group").unwrap(),
    )
    .guarantee(DeliveryGuarantee::AtMostOnce)
    .ack_mode(AckMode::AutoOnReceive)
    .max_retry(0)
    .retry_backoff(Duration::from_secs(1))
    .dead_letter_topic(Topic::new("no-retry.dlq").unwrap())
    .build()
    .unwrap();
    let (result, mut received) = mpsc::unbounded_channel();
    let sub = bus.subscribe(config, TryRetry(result)).await.unwrap();
    bus.publish(message("no-retry", "one"), PublishOptions::new())
        .await
        .unwrap();
    let (state, result) = timeout(Duration::from_secs(2), received.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state.attempt, 1);
    assert_eq!(state.max_attempt, 1);
    assert!(matches!(result, Err(EventBusError::Validation(_))));
    sub.close().await.unwrap();
    assert!(received.try_recv().is_err());
    assert_eq!(backend.stream_len("no-retry").await, 1);
    assert_eq!(backend.stream_len("no-retry.dlq").await, 0);
    assert_eq!(backend.pending_count("no-retry", "group").await, 0);
}

#[test]
fn at_most_once_rejects_conflicting_ack_and_retry_settings() {
    for mode in [
        AckMode::AutoOnReceive,
        AckMode::Manual,
        AckMode::AutoOnHandlerSuccess,
    ] {
        for retries in [0, 1] {
            let result = SubscriptionConfig::builder(
                Topic::new("strict").unwrap(),
                ConsumerGroup::new("strict").unwrap(),
            )
            .guarantee(DeliveryGuarantee::AtMostOnce)
            .ack_mode(mode)
            .max_retry(retries)
            .build();
            assert_eq!(
                result.is_ok(),
                mode == AckMode::AutoOnReceive && retries == 0
            );
        }
    }
}

#[test]
fn at_most_once_cannot_dead_letter_back_to_source() {
    let topic = Topic::new("no-loop").unwrap();
    let cfg = SubscriptionConfig::builder(topic.clone(), ConsumerGroup::new("group").unwrap())
        .guarantee(DeliveryGuarantee::AtMostOnce)
        .ack_mode(AckMode::AutoOnReceive)
        .dead_letter_topic(topic)
        .build();
    assert!(matches!(cfg, Err(EventBusError::Validation(_))));
}

#[tokio::test]
async fn failed_pre_ack_never_reaches_handler() {
    let (ack_started, mut acks) = mpsc::unbounded_channel();
    let (reads, _reads) = mpsc::unbounded_channel();
    let backend = Arc::new(DelayedAckBackend {
        inner: MemoryStreamBackend::default(),
        ack_started,
        reads,
        ack_release: Semaphore::new(0),
        reclaim_calls: AtomicUsize::new(0),
    });
    let bus = StreamBus::new(backend.clone(), StreamBusOptions::new()).unwrap();
    let cfg = SubscriptionConfig::builder(
        Topic::new("failed").unwrap(),
        ConsumerGroup::new("group").unwrap(),
    )
    .guarantee(DeliveryGuarantee::AtMostOnce)
    .ack_mode(AckMode::AutoOnReceive)
    .build()
    .unwrap();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let sub = bus.subscribe(cfg, CaptureDelivery(tx)).await.unwrap();
    bus.publish(message("failed", "one"), PublishOptions::new())
        .await
        .unwrap();
    timeout(Duration::from_secs(2), acks.recv())
        .await
        .unwrap()
        .unwrap();
    backend.ack_release.close();
    assert!(timeout(Duration::from_secs(2), sub.close())
        .await
        .unwrap()
        .is_err());
    assert!(rx.try_recv().is_err());
    assert_eq!(backend.inner.pending_count("failed", "group").await, 1);
}
