// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

// The timekeeper service tells the other services when a deadline of an order has been
// reached: when the store must begin to pick it at the latest, and when the time to
// collect it is over.
//
// It learns of the pickup slots from the "orders" topic, and publishes the deadlines
// reached to the "timekeeper" topic. Whether anything remains to be done at that time is
// not for the timekeeper to decide, but for the services that consume its events.
//
// This file starts the service, and contains the loop that consumes the events about
// orders. The loop that publishes an event about each deadline reached is in publish.go.
// The events are defined in events.go. The deadlines, along with their representation in
// the database, are in deadline.go.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/api"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/config"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/database"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/kafka"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/service"
)

const name = "timekeeper"

const (
	// batchSize is the maximum number of events read from Kafka at once.
	batchSize = 100
	// processTimeout bounds the time for one event, and thereby also how long the
	// consumer can delay the shutdown of the service.
	processTimeout = 10 * time.Second
	// commitTimeout bounds the time for committing the offsets of a batch.
	commitTimeout = 5 * time.Second
	// The time between two attempts to process an event doubles with each attempt, from
	// minBackoff to maxBackoff.
	minBackoff = 100 * time.Millisecond
	maxBackoff = 10 * time.Second
)

func main() { service.Run(name, run) }

// timekeeper holds the dependencies of the HTTP handlers and of both loops.
type timekeeper struct {
	db    *pgxpool.Pool
	rules deadlineRules
}

func run(ctx context.Context) error {
	db, err := database.Open(ctx, config.DatabaseURL(name))
	if err != nil {
		return err
	}
	// Runs after g.Wait returns, when everything that uses the database has stopped.
	defer db.Close()

	rules, err := readDeadlineRules()
	if err != nil {
		return err
	}
	t := &timekeeper{db: db, rules: rules}
	handler := t.registerHandlers()

	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return api.Serve(ctx, config.String("HTTP_ADDRESS", ":8083"), handler) })
	g.Go(func() error { return t.consumeOrders(ctx, config.KafkaBrokers()) })
	g.Go(func() error { return t.publishDeadlines(ctx, config.KafkaBrokers()) })
	return g.Wait()
}

// consumeOrders sets the deadlines according to the events about orders, until ctx is
// canceled. It then finishes the current event and returns nil. The offsets of that batch
// are not committed, so Kafka delivers all of it again after the next start. To process an
// event twice does no harm, see processEvent.
//
// This loop never publishes an event itself, not even if a deadline has already passed.
// That is left to publishDeadlines.
func (t *timekeeper) consumeOrders(ctx context.Context, brokers []string) error {
	consumer, err := kafka.NewConsumer(brokers, name, ordersTopic)
	if err != nil {
		return err
	}
	defer consumer.Close()

	// The offsets are committed in a goroutine, so that the loop can proceed with the next
	// batch in the meantime.
	processed := make(chan []*kgo.Record)
	var committer sync.WaitGroup
	committer.Go(func() { commitOffsets(ctx, consumer, processed) })
	// Deferred functions run in reverse order: the channel is closed, the goroutine ends
	// after the last commit, and only then is the client closed.
	defer committer.Wait()
	defer close(processed)

	for ctx.Err() == nil {
		records := readBatch(ctx, consumer)
		for _, record := range records {
			if err := t.processWithRetry(ctx, record); err != nil {
				return nil
			}
		}
		processed <- records
	}
	return nil
}

// readBatch waits for events and returns them, in the correct order for each partition.
// The result is empty if ctx is canceled, or if there is nothing but errors.
func readBatch(ctx context.Context, consumer *kgo.Client) []*kgo.Record {
	fetches := consumer.PollRecords(ctx, batchSize)
	if ctx.Err() == nil {
		// The client itself tries again, so there is no need to do anything about an error.
		fetches.EachError(func(topic string, partition int32, err error) {
			slog.Error("reading events", "topic", topic, "partition", partition, "error", err)
		})
	}
	return fetches.Records()
}

// processWithRetry attempts to process an event until it succeeds. It returns an error
// only if ctx is canceled in the meantime.
//
// NB: an event that can never be processed, for instance because its type is unknown,
// blocks all those behind it until the service has been corrected. Skipping it would
// instead leave the deadlines of an order wrong without anybody noticing.
func (t *timekeeper) processWithRetry(ctx context.Context, record *kgo.Record) error {
	for backoff := minBackoff; ctx.Err() == nil; backoff = min(2*backoff, maxBackoff) {
		err := t.processEvent(ctx, record)
		if err == nil {
			return nil
		}
		slog.Error("processing event", "topic", record.Topic, "partition", record.Partition,
			"offset", record.Offset, "retry_in", backoff, "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
	}
	return ctx.Err()
}

// processEvent sets the deadlines of an order according to an event.
//
// There is no need to recognize duplicates by the ID of the event, as is usual, because
// the processing is idempotent by nature. The same event always results in the same
// deadlines, and merely overwrites them with themselves. If they have already been
// published and deleted, they are published again, but with the same event IDs, so
// consumers recognize them as duplicates.
func (t *timekeeper) processEvent(ctx context.Context, record *kgo.Record) error {
	// An event that has been started is finished even when the service is shutting down.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), processTimeout)
	defer cancel()

	event, err := parseOrderEvent(record)
	if err != nil {
		return fmt.Errorf("parsing event: %w", err)
	}
	return pgx.BeginFunc(ctx, t.db, func(tx pgx.Tx) error {
		return t.updateDeadlines(ctx, tx, event)
	})
}

// updateDeadlines replaces the deadlines of an order according to what has happened to it.
//
// An event contains the complete state of the order, so there is no difference between
// a new order and one that has been rescheduled.
func (t *timekeeper) updateDeadlines(ctx context.Context, tx pgx.Tx, event orderEvent) error {
	switch event.Type {
	case orderPlaced, orderRescheduled:
		for _, d := range t.rules.deadlinesAfter(event) {
			if err := saveDeadline(ctx, tx, d); err != nil {
				return err
			}
		}
		return nil
	case orderCanceled:
		return deleteDeadlinesOfOrder(ctx, tx, event.OrderID)
	default:
		return fmt.Errorf("unknown event type %q", event.Type)
	}
}

// commitOffsets tells Kafka which events have been processed, one batch after the other,
// until the channel is closed. If a commit takes longer than the processing of the next
// batch, the consumer loop waits for it.
//
// A failure does no harm, hence merely a warning. The commit after the next batch
// supersedes this one, and should the service crash before then, Kafka delivers the
// events again, and they are processed again without harm.
func commitOffsets(ctx context.Context, consumer *kgo.Client, processed <-chan []*kgo.Record) {
	// The events have been processed, so their offsets are committed even when the
	// service is shutting down.
	ctx = context.WithoutCancel(ctx)
	for records := range processed {
		if err := commitBatch(ctx, consumer, records); err != nil {
			slog.Warn("committing offsets", "error", err)
		}
	}
}

func commitBatch(ctx context.Context, consumer *kgo.Client, records []*kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	return consumer.CommitRecords(ctx, records...)
}
