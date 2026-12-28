package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// metrics measures, per topic, how many events the relay publishes and how many are
// waiting in the outbox. An outbox that keeps growing shows that the relay cannot keep
// up, or cannot publish at all.
type metrics struct {
	db           *pgxpool.Pool
	published    metric.Int64Counter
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
	var publishedErr, sizeErr, registerErr error
	m.published, publishedErr = meter.Int64Counter("outbox.events.published",
		metric.WithDescription("Number of events published to Kafka"))
	// NB: every instance of the service reports the size of the same table. To add up
	// their values would count the events several times.
	m.size, sizeErr = meter.Int64ObservableGauge("outbox.size",
		metric.WithDescription("Number of events waiting to be published"))
	if err := errors.Join(publishedErr, sizeErr); err != nil {
		return nil, fmt.Errorf("creating metrics: %w", err)
	}
	m.registration, registerErr = meter.RegisterCallback(m.measureSize, m.size)
	if registerErr != nil {
		return nil, fmt.Errorf("registering metrics: %w", registerErr)
	}
	return m, nil
}

// stop ends the measurement of the size, which needs the database.
func (m *metrics) stop() {
	if err := m.registration.Unregister(); err != nil {
		slog.Warn("unregistering outbox metrics", "error", err)
	}
}

// countPublished counts events after their deletion from the outbox. Those that are
// published again after a failure are thus counted only once.
func (m *metrics) countPublished(ctx context.Context, records []*kgo.Record) {
	for _, record := range records {
		m.published.Add(ctx, 1, metric.WithAttributes(topicAttribute(Topic(record.Topic))))
	}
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
