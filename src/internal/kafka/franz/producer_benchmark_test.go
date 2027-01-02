package franz

import (
	"context"
	"fmt"
	"testing"
	"time"

	core "github.com/pagrus7/kaferry/src/internal/copy"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Complete immediately to isolate submission and delivery bookkeeping from broker latency.
type immediateProducer struct{ ProducerClient }

func (immediateProducer) TryProduce(_ context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
	done(r, nil)
}

func BenchmarkProducerSubmission(b *testing.B) {
	for _, count := range []int{0, 3, 24} {
		b.Run(fmt.Sprintf("headers-%d", count), func(b *testing.B) {
			now := time.Now()
			config := map[string]string{"message.timestamp.type": "CreateTime", "message.timestamp.difference.max.ms": "9223372036854775807"}
			s := &Sink{client: immediateProducer{}, topic: "test", configuration: config,
				settings:     settings{delivery: time.Minute, queueRecords: 64, queueBytes: 1 << 20, messageBytes: 1 << 20},
				lastMetadata: now, clock: &sinkClock{now: now}, reports: make(chan core.Delivery, 64)}
			r := core.Record{Key: []byte("key-001"), Value: make([]byte, 128), TimestampMS: new(now.UnixMilli())}
			for range count {
				r.Headers = append(r.Headers, core.Header{Name: "dup", Value: []byte{1}})
			}
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if err := s.Submit(ctx, r, core.Token{}); err != nil {
					b.Fatal(err)
				}
				if d := <-s.Deliveries(); d.Err != nil {
					b.Fatal(d.Err)
				}
			}
		})
	}
}
