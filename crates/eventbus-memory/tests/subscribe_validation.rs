//! Subscription-time validation: builder rejects bad configs and the bus
//! rejects unsupported balance modes.
//!
//! NOTE: a proptest-based round-trip for the AckFlusher is deferred to 0.3
//! (we have not pulled in `proptest` as a dev-dep yet).

use eventbus_core::{
    BackpressurePolicy, ConsumerGroup, OverflowStrategy, SubscriptionConfig, Topic,
};

#[test]
fn build_rejects_when_dependent_field_invalid() {
    // backpressure with invalid policy: max_pending_acks < max_in_flight
    let bp = BackpressurePolicy {
        max_in_flight: 4,
        max_pending_acks: 2,
        max_batch_size: 1,
        overflow_strategy: OverflowStrategy::Reject,
    };
    let res = SubscriptionConfig::builder(
        Topic::new("evt.x").unwrap(),
        ConsumerGroup::new("cg.x").unwrap(),
    )
    .backpressure(bp)
    .build();
    assert!(
        res.is_err(),
        "invalid backpressure policy must be rejected at build()"
    );
}

#[cfg(feature = "test-utils")]
#[tokio::test]
async fn subscription_validates_batch_capacity_retry_deadline_and_balance() {
    use std::sync::Arc;

    use eventbus_core::stream::{StreamBus, StreamBusOptions};
    use eventbus_core::{
        BoxFuture, ConsumerBalanceMode, DeliveryHandle, EventBusError, Handler, SubscriberExt,
    };
    use eventbus_memory::MemoryStreamBackend;

    let backend = Arc::new(MemoryStreamBackend::default());
    let bus = StreamBus::new(backend, StreamBusOptions::default()).expect("bus");

    struct Noop;
    impl Handler for Noop {
        fn handle(&self, _d: Box<dyn DeliveryHandle>) -> BoxFuture<'_, Result<(), EventBusError>> {
            Box::pin(async { Ok(()) })
        }
    }

    let largest_batch = StreamBus::new(
        Arc::new(MemoryStreamBackend::default()),
        StreamBusOptions::new().with_ack_batch_size(tokio::sync::Semaphore::MAX_PERMITS / 4),
    )
    .unwrap();
    let valid = SubscriptionConfig::builder(
        Topic::new("evt.batch").unwrap(),
        ConsumerGroup::new("cg.batch").unwrap(),
    )
    .build()
    .unwrap();
    largest_batch
        .subscribe(valid, Noop)
        .await
        .unwrap()
        .close()
        .await
        .unwrap();

    let invalid_time = SubscriptionConfig::builder(
        Topic::new("evt.time").unwrap(),
        ConsumerGroup::new("cg.time").unwrap(),
    )
    .max_retry(0)
    .retry_backoff(std::time::Duration::MAX)
    .build()
    .unwrap();
    assert!(matches!(
        bus.subscribe_with(invalid_time, Noop).await,
        Err(eventbus_core::EventBusError::Validation(_))
    ));
    let cfg = SubscriptionConfig::builder(
        Topic::new("evt.fanout").unwrap(),
        ConsumerGroup::new("cg.fanout").unwrap(),
    )
    .balance(ConsumerBalanceMode::FanOut)
    .build()
    .expect("FanOut is build-valid; bus rejects at subscribe time");

    let res = bus.subscribe_with(cfg, Noop).await;
    assert!(res.is_err(), "FanOut should be rejected at subscribe time");
}
