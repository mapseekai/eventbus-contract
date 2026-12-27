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
	if incoming.UUID != "one" || !bytes.Equal(incoming.Payload, []byte{0, 255, 1}) || !maps.Equal(incoming.Metadata, expected) {
		log.Fatalf("unexpected Rust message %q %x %v", incoming.UUID, incoming.Payload, incoming.Metadata)
	}

	outgoing := message.NewMessage("go-1", []byte{255, 0, 2})
	outgoing.Metadata = message.Metadata{
		"type": "Receipt", "source": "billing", "partition_key": "acct-2",
		"content_type": "application/octet-stream", "event_version": "v3",
		"idempotency-key": "op-2", "tenant": "租户", "name": "go.Receipt",
	}
	fields, err := codec.Marshal(stream, outgoing)
	check(err)
	check(client.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: fields}).Err())
}
