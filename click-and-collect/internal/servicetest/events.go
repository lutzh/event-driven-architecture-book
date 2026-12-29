// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

//go:build integration

package servicetest

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/outbox"
)

// EncodedEvent is an event as it is stored in the outbox or in Kafka.
type EncodedEvent struct {
	Topic, Key, EventType, SchemaName, SchemaVersion, TraceParent string
	Value                                                         []byte
}

// Publish publishes event to Kafka, in place of the service from which it usually comes,
// and with DefaultTraceParent as its traceparent.
func Publish(t *testing.T, brokers string, topic outbox.Topic, key string, event outbox.Event) {
	t.Helper()
	record, err := outbox.NewRecord(topic, key, event, DefaultTraceParent)
	if err != nil {
		t.Fatalf("creating record: %v", err)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers))
	if err != nil {
		t.Fatalf("creating Kafka client: %v", err)
	}
	defer client.Close()
	if err := client.ProduceSync(t.Context(), record).FirstErr(); err != nil {
		t.Fatalf("publishing event: %v", err)
	}
}

// Consume reads the first count events of topic.
func Consume(t *testing.T, brokers string, topic outbox.Topic, count int) []EncodedEvent {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers),
		kgo.ConsumeTopics(string(topic)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("creating Kafka client: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var records []*kgo.Record
	for len(records) < count {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("consuming: got %d of %d records: %v", len(records), count, err)
		}
		records = append(records, fetches.Records()...)
	}
	if len(records) > count {
		t.Fatalf("got %d records, want %d", len(records), count)
	}
	events := make([]EncodedEvent, len(records))
	for i, record := range records {
		events[i] = fromRecord(record)
	}
	return events
}

// fromRecord returns the event in a Kafka record.
func fromRecord(record *kgo.Record) EncodedEvent {
	headers := map[string]string{}
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	return EncodedEvent{
		Topic:         record.Topic,
		Key:           string(record.Key),
		EventType:     headers["event_type"],
		SchemaName:    headers["schema_name"],
		SchemaVersion: headers["schema_version"],
		TraceParent:   headers["traceparent"],
		Value:         record.Value,
	}
}

// CommittedEvents reads all events in the outbox. It uses its own connection, so
// it sees only what the service has committed.
func CommittedEvents(t *testing.T, databaseURL string) []EncodedEvent {
	t.Helper()
	db, err := pgx.Connect(t.Context(), databaseURL)
	if err != nil {
		t.Fatalf("connecting to database: %v", err)
	}
	defer db.Close(context.Background())
	rows, err := db.Query(t.Context(),
		`SELECT topic, key, event_type, schema_name, schema_version, traceparent, value FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatalf("querying outbox: %v", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (EncodedEvent, error) {
		var e EncodedEvent
		err := row.Scan(&e.Topic, &e.Key, &e.EventType, &e.SchemaName, &e.SchemaVersion, &e.TraceParent, &e.Value)
		return e, err
	})
	if err != nil {
		t.Fatalf("reading outbox: %v", err)
	}
	return events
}

// WaitForBlockedUpdate waits until a transaction is blocked in an update of table.
func WaitForBlockedUpdate(t *testing.T, databaseURL, table string) {
	t.Helper()
	db, err := pgx.Connect(t.Context(), databaseURL)
	if err != nil {
		t.Fatalf("connecting to database: %v", err)
	}
	defer db.Close(context.Background())
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var blocked bool
		if err := db.QueryRow(t.Context(),
			`SELECT EXISTS (SELECT FROM pg_stat_activity
			 WHERE wait_event_type = 'Lock' AND query LIKE 'UPDATE ' || $1 || ' %')`, table).Scan(&blocked); err != nil {
			t.Fatalf("querying activity: %v", err)
		}
		if blocked {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no update was blocked")
}
