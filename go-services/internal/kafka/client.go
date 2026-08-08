// Package kafkaclient centralizes how every Go service talks to Redpanda so
// timeouts, batching, and acknowledgement settings stay consistent across
// the ingestor, router, and aggregator instead of being copy-pasted three times.
package kafkaclient

import (
	"time"

	"github.com/segmentio/kafka-go"
)

// NewWriter returns a kafka.Writer for the given topic. It's safe for
// concurrent use by multiple goroutines, which the router relies on.
func NewWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},
		BatchTimeout: 200 * time.Millisecond,
		RequiredAcks: kafka.RequireOne,
		AllowAutoTopicCreation: true,
	}
}

// NewReader returns a kafka.Reader bound to a consumer group, using manual
// offset commits (callers must call CommitMessages after successfully
// processing each message) rather than Reader.ReadMessage's implicit commits.
func NewReader(brokers []string, topic, groupID string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  groupID,
		MinBytes: 1,
		MaxBytes: 10e6,
		MaxWait:  500 * time.Millisecond,
	})
}
