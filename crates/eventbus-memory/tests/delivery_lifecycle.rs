//! Capacity follows handlers, transferred deliveries, and queued confirmations.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use eventbus_core::stream::{FetchedEntry, StreamBackend};
use eventbus_core::{
    AckMode, BoxFuture, ConsumerGroup, DeliveryHandle, EventBusError, Handler, Headers, Message,
    PublishOptions, StreamBus, StreamBusOptions, SubscriptionConfig, Topic,
};
use eventbus_memory::MemoryStreamBackend;
use tokio::sync::{mpsc, Semaphore};
use tokio::time::timeout;

const READY: Duration = Duration::from_secs(2);
const QUIET: Duration = Duration::from_millis(40);

fn message(uid: &str) -> Message {
    Message {
        uid: uid.into(),
        topic: Topic::new("lifecycle").unwrap(),
        key: String::new(),
        kind: "test".into(),
        source: "tests".into(),
        occurred_at: chrono::Utc::now(),
        headers: Headers::new(),
        payload: bytes::Bytes::new(),
        content_type: None,
        event_version: None,
        idempotency_key: None,
        expires_at: None,
        trace_uid: None,
        correlation_uid: None,
    }
}

fn config(limit: usize, ack_mode: AckMode) -> SubscriptionConfig {
    SubscriptionConfig::builder(
        Topic::new("lifecycle").unwrap(),
        ConsumerGroup::new("group").unwrap(),
    )
    .max_in_flight(limit)
    .ack_mode(ack_mode)
    .build()
    .unwrap()
}

fn options() -> StreamBusOptions {
    StreamBusOptions::new()
        .with_block_timeout(Duration::from_millis(5))
        .with_ack_batch_size(1)
}

#[derive(Clone, Copy, Debug)]
enum Finalize {
    EarlyAck,
    Drop,
    AfterWork,
}

struct HoldHandler {
    finalize: Finalize,
    started: mpsc::UnboundedSender<()>,
    release: Arc<Semaphore>,
}

impl Handler for HoldHandler {
    fn handle(
        &self,
        delivery: Box<dyn DeliveryHandle>,
    ) -> BoxFuture<'_, Result<(), EventBusError>> {
        Box::pin(async move {
            let remaining = match self.finalize {
                Finalize::EarlyAck => {
                    delivery.ack().await?;
                    None
                }
                Finalize::Drop => {
                    drop(delivery);
                    None
                }
                Finalize::AfterWork => Some(delivery),
            };
            self.started.send(()).unwrap();
            self.release.acquire().await.unwrap().forget();
            if let Some(delivery) = remaining {
                delivery.ack().await?;
            }
            Ok(())
        })
    }
}

#[tokio::test]
async fn early_ack_and_drop_keep_capacity_until_the_handler_finishes() {
    for (finalize, ack_mode) in [
        (Finalize::EarlyAck, AckMode::Manual),
        (Finalize::Drop, AckMode::Manual),
        (Finalize::AfterWork, AckMode::Manual),
        (Finalize::EarlyAck, AckMode::AutoOnReceive),
        (Finalize::Drop, AckMode::AutoOnReceive),
        (Finalize::EarlyAck, AckMode::AutoOnHandlerSuccess),
        (Finalize::Drop, AckMode::AutoOnHandlerSuccess),
    ] {
        let backend = Arc::new(MemoryStreamBackend::default());
        let bus = StreamBus::new(Arc::clone(&backend), options()).unwrap();
        let (started, mut received) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let sub = bus
            .subscribe(
                config(2, ack_mode),
                HoldHandler {
                    finalize,
                    started,
                    release: Arc::clone(&release),
                },
            )
            .await
            .unwrap();
        // Publish separately: an early finalization must not allow a later
        // read to start more work while these handlers are still running.
        for uid in ["one", "two"] {
            bus.publish(message(uid), PublishOptions::new())
                .await
                .unwrap();
            timeout(READY, received.recv()).await.unwrap().unwrap();
        }
        bus.publish(message("three"), PublishOptions::new())
            .await
            .unwrap();
        let exceeded_capacity = timeout(QUIET, received.recv()).await.is_ok();
        release.add_permits(3);
        if !exceeded_capacity {
            timeout(READY, received.recv()).await.unwrap().unwrap();
        }
        timeout(READY, sub.close()).await.unwrap().unwrap();
        assert!(
            !exceeded_capacity,
            "capacity was released by {finalize:?} in {ack_mode:?}"
        );
        let pending = backend.pending_count("lifecycle", "group").await;
        assert_eq!(
            pending,
            if matches!(finalize, Finalize::Drop) && ack_mode == AckMode::Manual {
                3
            } else {
                0
            }
        );
    }
}

struct GatedAckBackend {
    inner: MemoryStreamBackend,
    entered: mpsc::UnboundedSender<()>,
    gate: Semaphore,
    completed: AtomicUsize,
}

impl StreamBackend for GatedAckBackend {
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
        self.inner
            .read_new(stream, group, consumer, count, wait)
            .await
    }

    async fn ack(&self, stream: &str, group: &str, id: &str) -> Result<(), EventBusError> {
        self.entered.send(()).unwrap();
        self.gate.acquire().await.unwrap().forget();
        self.inner.ack(stream, group, id).await?;
        self.completed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct CancelAck(mpsc::UnboundedSender<bool>);

impl Handler for CancelAck {
    fn handle(
        &self,
        delivery: Box<dyn DeliveryHandle>,
    ) -> BoxFuture<'_, Result<(), EventBusError>> {
        Box::pin(async move {
            let wait = if delivery.message().uid.starts_with("blocked-") {
                Duration::from_millis(10)
            } else {
                READY
            };
            let cancelled = match timeout(wait, delivery.ack()).await {
                Ok(result) => {
                    result?;
                    false
                }
                Err(_) => true,
            };
            self.0.send(cancelled).unwrap();
            Ok(())
        })
    }
}

#[tokio::test]
async fn cancelled_ack_keeps_capacity_until_the_backend_finishes() {
    for (capacity, abort) in [(1, false), (2, false), (1, true), (2, true)] {
        let (entered, mut ack_entered) = mpsc::unbounded_channel();
        let backend = Arc::new(GatedAckBackend {
            inner: MemoryStreamBackend::default(),
            entered,
            gate: Semaphore::new(0),
            completed: AtomicUsize::new(0),
        });
        let bus = StreamBus::new(Arc::clone(&backend), options()).unwrap();
        let (handled, mut ack_results) = mpsc::unbounded_channel();
        let sub = bus
            .subscribe(config(capacity, AckMode::Manual), CancelAck(handled))
            .await
            .unwrap();
        for index in 0..capacity {
            bus.publish(message(&format!("blocked-{index}")), PublishOptions::new())
                .await
                .unwrap();
            assert!(timeout(READY, ack_results.recv()).await.unwrap().unwrap());
        }
        timeout(READY, ack_entered.recv()).await.unwrap().unwrap();
        for index in capacity..4 {
            bus.publish(message(&format!("message-{index}")), PublishOptions::new())
                .await
                .unwrap();
        }
        // Handlers have ended. One ACK is executing and, with capacity two,
        // another is queued behind it; both must retain their capacity.
        assert!(timeout(QUIET, ack_results.recv()).await.is_err());
        assert_eq!(
            backend.inner.pending_count("lifecycle", "group").await,
            capacity
        );
        if abort {
            timeout(READY, sub.abort()).await.unwrap().unwrap();
        }
        backend.gate.add_permits(4);
        let expected = if abort { capacity } else { 4 };
        if !abort {
            for _ in capacity..expected {
                assert!(!timeout(READY, ack_results.recv()).await.unwrap().unwrap());
            }
            timeout(READY, sub.close()).await.unwrap().unwrap();
        }
        timeout(READY, async {
            while backend.completed.load(Ordering::SeqCst) != expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(backend.inner.pending_count("lifecycle", "group").await, 0);
    }
}

struct HandoffHandler {
    handed_off: mpsc::UnboundedSender<Box<dyn DeliveryHandle>>,
    started: mpsc::UnboundedSender<String>,
    release: Arc<Semaphore>,
}

impl Handler for HandoffHandler {
    fn handle(
        &self,
        delivery: Box<dyn DeliveryHandle>,
    ) -> BoxFuture<'_, Result<(), EventBusError>> {
        Box::pin(async move {
            match delivery.message().uid.as_str() {
                "handoff" => {
                    assert!(self.handed_off.send(delivery).is_ok());
                    Ok(())
                }
                "blocked" => {
                    self.started.send("blocked".into()).unwrap();
                    self.release.acquire().await.unwrap().forget();
                    delivery.ack().await
                }
                _ => {
                    delivery.ack().await?;
                    self.started.send("next".into()).unwrap();
                    Ok(())
                }
            }
        })
    }
}

#[tokio::test]
async fn transferred_delivery_holds_capacity_and_wakes_a_waiting_consumer() {
    for acknowledge in [false, true] {
        let backend = Arc::new(MemoryStreamBackend::default());
        let bus = StreamBus::new(Arc::clone(&backend), options()).unwrap();
        let (handed_off, mut deliveries) = mpsc::unbounded_channel();
        let (started, mut started_rx) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let sub = bus
            .subscribe(
                config(2, AckMode::Manual),
                HandoffHandler {
                    handed_off,
                    started,
                    release: Arc::clone(&release),
                },
            )
            .await
            .unwrap();
        for uid in ["handoff", "blocked"] {
            bus.publish(message(uid), PublishOptions::new())
                .await
                .unwrap();
        }
        let delivery = timeout(READY, deliveries.recv()).await.unwrap().unwrap();
        assert_eq!(
            timeout(READY, started_rx.recv()).await.unwrap().unwrap(),
            "blocked"
        );
        bus.publish(message("next"), PublishOptions::new())
            .await
            .unwrap();
        assert!(timeout(QUIET, started_rx.recv()).await.is_err());
        if acknowledge {
            timeout(READY, delivery.ack()).await.unwrap().unwrap();
        } else {
            drop(delivery);
        }
        // The sibling handler remains blocked: only the transferred delivery
        // can wake the capacity wait and let the next message through.
        assert_eq!(
            timeout(READY, started_rx.recv()).await.unwrap().unwrap(),
            "next"
        );
        release.add_permits(1);
        timeout(READY, sub.close()).await.unwrap().unwrap();
        assert_eq!(
            backend.pending_count("lifecycle", "group").await,
            usize::from(!acknowledge)
        );
    }
}
