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
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	// pollInterval is how long the relay waits before it looks for new events,
	// after it found none or failed. It adds to the latency of every event.
	pollInterval = 500 * time.Millisecond
	// batchSize is the maximum number of events published in one transaction.
	batchSize = 100
	// batchTimeout bounds the time for one batch, and thereby also how long the
	// relay can delay the shutdown of the service.
	batchTimeout = 10 * time.Second
	// relayLock names the PostgreSQL advisory lock held while publishing. Advisory
	// locks are scoped to a database, and each service has its own, so the relays
	// of different services do not obstruct one another.
	relayLock = "outbox-relay"
)

// RunRelay publishes the events in the outbox table to Kafka until ctx is
// canceled. It then finishes the current batch and returns nil.
//
// Failure to reach the database or Kafka does not stop the relay: the events
// remain in the table, and the relay tries again. An error is returned only if the
// Kafka client or the metrics cannot be created.
func RunRelay(ctx context.Context, db *pgxpool.Pool, brokers []string) error {
	kafka, err := NewProducer(brokers)
	if err != nil {
		return err
	}
	defer kafka.Close()

	metrics, err := newMetrics(db)
	if err != nil {
		return err
	}
	defer metrics.stop()

	for ctx.Err() == nil {
		published, err := publishBatch(ctx, db, kafka)
		if err != nil {
			slog.Error("publishing events from outbox", "error", err)
		}
		metrics.rememberTopics(published)
		if err == nil && len(published) == batchSize {
			// There are, in all likelihood, more events waiting.
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(pollInterval):
		}
	}
	return nil
}

// NewProducer returns a client that publishes events, and measures how many. The caller
// must close it.
func NewProducer(brokers []string) (*kgo.Client, error) {
	counter, err := newPublishedCounter()
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		// By default, the client waits without limit for the outcome of records it
		// has sent, to avoid duplicates. Events may be published twice anyway, so it is
		// preferable to give up when the context expires than to hold up the shutdown.
		kgo.AllowIdempotentProduceCancellation(),
		kgo.WithHooks(counter),
	)
	if err != nil {
		return nil, fmt.Errorf("creating Kafka producer: %w", err)
	}
	return client, nil
}

// publishBatch publishes the oldest events in the outbox and deletes them. It
// returns the events published.
//
// NB: should Kafka permanently reject an event, for instance because it is too
// large, the relay retries it indefinitely and publishes nothing after it.
// Skipping the event would instead leave consumers with a gap in the sequence
// numbers.
func publishBatch(ctx context.Context, db *pgxpool.Pool, kafka *kgo.Client) ([]*kgo.Record, error) {
	// A batch that has started is finished even when the service is shutting down.
	// Aborting it would publish the same events again after the restart.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), batchTimeout)
	defer cancel()

	var published []*kgo.Record
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		// Only one instance of the service may publish at a time. Two relays
		// working in parallel could publish the events of an entity in the wrong
		// order. PostgreSQL releases the lock when the transaction ends, even should
		// the instance crash, whereupon another instance may take over.
		locked, err := tryLock(ctx, tx)
		if err != nil {
			return fmt.Errorf("acquiring relay lock: %w", err)
		}
		if !locked {
			return nil
		}

		ids, records, err := readBatch(ctx, tx)
		if err != nil {
			return fmt.Errorf("reading outbox: %w", err)
		}
		if len(records) == 0 {
			return nil
		}

		// Waits until Kafka has acknowledged all records. If one fails, the client
		// also fails the later ones in the same partition, so retrying the whole
		// batch does not alter the order.
		if err := kafka.ProduceSync(ctx, records...).FirstErr(); err != nil {
			return fmt.Errorf("producing to Kafka: %w", err)
		}

		// Should the service crash here, the events are in Kafka and still in the
		// outbox, and will be published again.
		if err := deleteBatch(ctx, tx, ids); err != nil {
			return fmt.Errorf("deleting published events: %w", err)
		}
		published = records
		return nil
	})
	if err != nil {
		return nil, err
	}
	return published, nil
}

// tryLock acquires the relay lock until the end of the transaction. It returns false
// if another instance holds the lock.
func tryLock(ctx context.Context, tx pgx.Tx) (bool, error) {
	var locked bool
	// The key of an advisory lock is a number, hence the hash of the name.
	err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))`, relayLock).Scan(&locked)
	return locked, err
}

// readBatch returns the oldest events in the outbox as Kafka records, along with
// their IDs in the table.
func readBatch(ctx context.Context, tx pgx.Tx) ([]int64, []*kgo.Record, error) {
	rows, err := tx.Query(ctx,
		`SELECT id, topic, key, event_type, schema_name, schema_version, traceparent, value
		 FROM outbox ORDER BY id LIMIT $1`, batchSize)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var ids []int64
	var records []*kgo.Record
	for rows.Next() {
		var id int64
		var m message
		if err := rows.Scan(&id, &m.topic, &m.key, &m.eventType, &m.schemaName, &m.schemaVersion, &m.traceParent, &m.value); err != nil {
			return nil, nil, err
		}
		ids = append(ids, id)
		records = append(records, m.record())
	}
	return ids, records, rows.Err()
}

// deleteBatch deletes the events with the given IDs in the table.
func deleteBatch(ctx context.Context, tx pgx.Tx, ids []int64) error {
	_, err := tx.Exec(ctx, `DELETE FROM outbox WHERE id = ANY($1)`, ids)
	return err
}
