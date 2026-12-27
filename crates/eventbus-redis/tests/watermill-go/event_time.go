// Send three historical wire shapes through Rust retry and dead lettering.
package main

import (
	"context"
	"log"

	"github.com/ThreeDotsLabs/watermill-redisstream/pkg/redisstream"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/redis/go-redis/v9"
)

var declarations = map[string]string{
	"offset":  "2024-01-02T11:04:06.987654321+08:00",
	"legacy":  "",
	"invalid": "not-a-time",
}

func publishTimes(opts *redis.Options, stream string) {
	pub, err := redisstream.NewPublisher(redisstream.PublisherConfig{Client: redis.NewClient(opts)}, nil)
	check(err)
	defer func() { check(pub.Close()) }()
	for id, raw := range declarations {
		msg := message.NewMessage(id, []byte(id))
		msg.Metadata.Set("name", "sales.created.v2")
		msg.Metadata.Set("event_type", "order.created")
		if raw != "" {
			msg.Metadata.Set(eventTime, raw)
		}
		check(pub.Publish(stream, msg))
	}
}

func verifyTimes(ctx context.Context, opts *redis.Options, stream string) {
	client := redis.NewClient(opts)
	defer client.Close()
	codec := redisstream.DefaultMarshallerUnmarshaller{}
	for _, key := range []string{stream, stream + ".dlq"} {
		entries, err := client.XRange(ctx, key, "-", "+").Result()
		check(err)
		seen := map[string]int{}
		dead := key != stream
		for _, entry := range entries {
			msg, err := codec.Unmarshal(entry.Values)
			check(err)
			want, known := declarations[msg.UUID]
			raw, present := msg.Metadata[eventTime]
			if !known || string(msg.Payload) != msg.UUID || present != (want != "") || raw != want ||
				msg.Metadata["name"] != "sales.created.v2" || msg.Metadata["event_type"] != "order.created" {
				log.Fatalf("unexpected %s entry %s: %v", key, msg.UUID, msg.Metadata)
			}
			if dead && msg.Metadata["dead-letter-reason"] != "retry-me" {
				log.Fatal("missing dead-letter reason")
			}
			if (dead || seen[msg.UUID] > 0) && msg.Metadata["retry-attempt"] != "1" {
				log.Fatal("missing retry attempt")
			}
			seen[msg.UUID]++
		}
		wantCount := 2
		if dead {
			wantCount = 1
		}
		for id := range declarations {
			if seen[id] != wantCount {
				log.Fatalf("%s: got %d entries for %s, want %d", key, seen[id], id, wantCount)
			}
		}
	}
}
