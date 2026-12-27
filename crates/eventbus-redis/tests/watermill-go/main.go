// Exercise the official Go codec against the wire values stored by Redis.
package main

import (
	"bytes"
	"context"
	"log"
	"maps"
	"os"
	"time"

	"github.com/ThreeDotsLabs/watermill-redisstream/pkg/redisstream"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/message/router/middleware"
	"github.com/redis/go-redis/v9"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	opts, err := redis.ParseURL(os.Getenv("EVENTBUS_REDIS_URL"))
	check(err)
	if len(os.Args) == 3 {
		switch os.Args[2] {
		case "cqrs", "cqrs-custom":
			cqrsRoundtrip(ctx, opts, os.Args[1], os.Args[2] == "cqrs-custom")
			return
		case "publish-times":
			publishTimes(opts, os.Args[1])
			return
		case "verify-times":
			verifyTimes(ctx, opts, os.Args[1])
			return
		}
	}
	client := redis.NewClient(opts)
	defer client.Close()
	stream := os.Args[1]
	entries, err := client.XRange(ctx, stream, "-", "+").Result()
	check(err)
	if len(entries) != 1 {
		log.Fatalf("expected a single Rust entry, got %d", len(entries))
	}
	codec := redisstream.DefaultMarshallerUnmarshaller{}
	incoming, err := codec.Unmarshal(entries[0].Values)
	check(err)
	expected := message.Metadata{
		"event_type": "Invoice", "producer": "ledger", "key": "acct-1",
		"content-type": "application/octet-stream", "event-version": "v2",
		"idempotency-key": "op-1", "tenant": "租户",
	}
	correlate := len(os.Args) == 3 && os.Args[2] == "correlation"
	if correlate {
		expected["correlation_id"] = "rust-request"
		expected["traceparent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		expected["tracestate"] = "vendor=rust"
		expected["baggage"] = "tenant=acme,region=west"
		if middleware.MessageCorrelationID(incoming) != "rust-request" {
			log.Fatal("missing Rust correlation ID")
		}
		handler := middleware.CorrelationID(func(_ *message.Message) ([]*message.Message, error) {
			return []*message.Message{message.NewMessage("child", nil)}, nil
		})
		children, err := handler(incoming)
		check(err)
		if len(children) != 1 || middleware.MessageCorrelationID(children[0]) != "rust-request" {
			log.Fatal("middleware did not propagate correlation ID")
		}
	}
	if incoming.UUID != "one" || !bytes.Equal(incoming.Payload, []byte{0, 255, 1}) || !maps.Equal(incoming.Metadata, expected) {
		log.Fatalf("unexpected Rust message %q %x %v", incoming.UUID, incoming.Payload, incoming.Metadata)
	}

	outgoing := message.NewMessage("go-1", []byte{255, 0, 2})
	outgoing.Metadata = message.Metadata{
		"type": "Receipt", "source": "billing", "partition_key": "acct-2",
		"content_type": "application/octet-stream", "event_version": "v3",
		"idempotency-key": "op-2", "tenant": "租户", "name": "go.Receipt",
	}
	if correlate {
		middleware.SetCorrelationID("go-request", outgoing)
		outgoing.Metadata.Set("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
		outgoing.Metadata.Set("tracestate", "vendor=go")
		outgoing.Metadata.Set("baggage", "tenant=example,region=east")
	}
	fields, err := codec.Marshal(stream, outgoing)
	check(err)
	check(client.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: fields}).Err())
}
