// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// publishedCounter counts, per topic, the events published. It is a hook, which the Kafka
// client calls when it knows the outcome of a record.
type publishedCounter struct {
	published metric.Int64Counter
}

func newPublishedCounter() (publishedCounter, error) {
	published, err := otel.Meter("outbox").Int64Counter("outbox.events.published",
		metric.WithDescription("Number of events published to Kafka"))
	if err != nil {
		return publishedCounter{}, fmt.Errorf("creating metric: %w", err)
	}
	return publishedCounter{published: published}, nil
}

// OnProduceRecordUnbuffered counts a record that Kafka has acknowledged. An event that is
// published again after a failure counts again.
func (c publishedCounter) OnProduceRecordUnbuffered(record *kgo.Record, err error) {
	if err == nil {
		c.published.Add(context.Background(), 1, metric.WithAttributes(topicAttribute(Topic(record.Topic))))
	}
}

// metrics measures, per topic, how many events are waiting in the outbox. An outbox that
// keeps growing shows that the relay cannot keep up, or cannot publish at all.
type metrics struct {
	db           *pgxpool.Pool
	size         metric.Int64ObservableGauge
	registration metric.Registration

	// mu guards topics, as the size is measured concurrently with the publishing.
	mu sync.Mutex
	// topics contains all topics of which an event has been seen. Without it, the size
	// would not be reported as 0 once the outbox is empty, but not at all.
	topics map[Topic]bool
}

// newMetrics begins to measure the size of the outbox in db, until stop is called.
func newMetrics(db *pgxpool.Pool) (*metrics, error) {
	m := &metrics{db: db, topics: map[Topic]bool{}}
	meter := otel.Meter("outbox")
	var err error
	// NB: every instance of the service reports the size of the same table. To add up
	// their values would count the events several times.
	m.size, err = meter.Int64ObservableGauge("outbox.size",
		metric.WithDescription("Number of events waiting to be published"))
	if err != nil {
		return nil, fmt.Errorf("creating metric: %w", err)
	}
	m.registration, err = meter.RegisterCallback(m.measureSize, m.size)
	if err != nil {
		return nil, fmt.Errorf("registering metric: %w", err)
	}
	return m, nil
}

// stop ends the measurement of the size, which needs the database.
func (m *metrics) stop() {
	if err := m.registration.Unregister(); err != nil {
		slog.Warn("unregistering outbox metrics", "error", err)
	}
}

// rememberTopics makes the size be reported for the topics of the records.
func (m *metrics) rememberTopics(records []*kgo.Record) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, record := range records {
		m.topics[Topic(record.Topic)] = true
	}
}

// measureSize is called whenever the metrics are about to be sent.
func (m *metrics) measureSize(ctx context.Context, observer metric.Observer) error {
	sizes, err := readSizes(ctx, m.db)
	if err != nil {
		return fmt.Errorf("measuring outbox: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for topic := range sizes {
		m.topics[topic] = true
	}
	for topic := range m.topics {
		observer.ObserveInt64(m.size, sizes[topic], metric.WithAttributes(topicAttribute(topic)))
	}
	return nil
}

// readSizes returns the number of events in the outbox for each topic that has any.
func readSizes(ctx context.Context, db *pgxpool.Pool) (map[Topic]int64, error) {
	rows, err := db.Query(ctx, `SELECT topic, count(*) FROM outbox GROUP BY topic`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	sizes := map[Topic]int64{}
	for rows.Next() {
		var topic Topic
		var size int64
		if err := rows.Scan(&topic, &size); err != nil {
			return nil, err
		}
		sizes[topic] = size
	}
	return sizes, rows.Err()
}

func topicAttribute(topic Topic) attribute.KeyValue {
	return attribute.String("topic", string(topic))
}
