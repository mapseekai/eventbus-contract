package main

import (
	"context"
	"log"
	"time"

	"github.com/ThreeDotsLabs/watermill-redisstream/pkg/redisstream"
	"github.com/ThreeDotsLabs/watermill/components/cqrs"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/redis/go-redis/v9"
)

type OrderCreated struct {
	OrderID string `json:"order_id"`
}

type Receipt struct {
	OrderID string `json:"order_id"`
}

const eventTime = "eventbus.occurred_at"

func cqrsRoundtrip(ctx context.Context, opts *redis.Options, stream string) {
	router, err := message.NewRouter(message.RouterConfig{}, nil)
	check(err)
	marshaler := cqrs.JSONMarshaler{}
	processor, err := cqrs.NewEventProcessorWithConfig(router, cqrs.EventProcessorConfig{
		Marshaler:         marshaler,
		AckOnUnknownEvent: false,
		GenerateSubscribeTopic: func(cqrs.EventProcessorGenerateSubscribeTopicParams) (string, error) {
			return stream, nil
		},
		SubscriberConstructor: func(cqrs.EventProcessorSubscriberConstructorParams) (message.Subscriber, error) {
			return redisstream.NewSubscriber(redisstream.SubscriberConfig{
				Client: redis.NewClient(opts), ConsumerGroup: "orders-go", OldestId: "0",
				DisableIndefiniteInitialBlock: true,
			}, nil)
		},
	})
	check(err)

	handled := make(chan string, 1)
	check(processor.AddHandlers(cqrs.NewEventHandler("receive-order", func(ctx context.Context, order *OrderCreated) error {
		msg := cqrs.OriginalMessageFromCtx(ctx)
		instant, err := time.Parse(time.RFC3339Nano, msg.Metadata.Get(eventTime))
		check(err)
		if !instant.Equal(time.Date(2024, 1, 2, 3, 4, 5, 123456789, time.UTC)) ||
			marshaler.NameFromMessage(msg) != "main.OrderCreated" ||
			msg.Metadata.Get("event_type") != "order.created" ||
			msg.Metadata.Get("correlation_id") != "request-7" ||
			order.OrderID != "order-42" {
			log.Fatal("unexpected event time, metadata or decoded order")
		}
		handled <- order.OrderID
		return nil
	})))

	// Exercise the processor's own unknown-event policy without leaving a
	// deliberately unprocessable entry in the Redis consumer group.
	wrong := message.NewMessage("unknown", []byte(`{"order_id":"order-42"}`))
	wrong.Metadata.Set("name", "order.created")
	if _, err := router.Handlers()["receive-order"](wrong); err == nil {
		log.Fatal("processor accepted event_type in place of the CQRS name")
	}

	done := make(chan error, 1)
	go func() { done <- router.Run(ctx) }()
	var id string
	select {
	case id = <-handled:
	case err := <-done:
		log.Fatalf("router stopped before delivery: %v", err)
	case <-ctx.Done():
		log.Fatal(ctx.Err())
	}
	check(router.Close())
	check(<-done)

	// Publish a distinct Go event after the subscriber has stopped.
	receipt, err := marshaler.Marshal(&Receipt{OrderID: id})
	check(err)
	receipt.Metadata.Set("event_type", "order.receipted")
	receipt.Metadata.Set(eventTime, "2024-01-02T11:04:06.987654321+08:00")
	pub, err := redisstream.NewPublisher(redisstream.PublisherConfig{Client: redis.NewClient(opts)}, nil)
	check(err)
	check(pub.Publish(stream, receipt))
	check(pub.Close())
}
