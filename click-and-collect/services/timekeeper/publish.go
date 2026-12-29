// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/outbox"
)

const (
	// pollInterval is how long publishDeadlines waits before it looks again, after it
	// found no deadline that is due, or failed.
	pollInterval = 500 * time.Millisecond
	// publishBatchSize is the maximum number of events published in one transaction.
	publishBatchSize = 100
	// publishTimeout bounds the time for one batch, and thereby also how long
	// publishDeadlines can delay the shutdown of the service.
	publishTimeout = 10 * time.Second
)

// publishDeadlines publishes an event about each deadline that has been reached, until ctx
// is canceled. It then finishes the current batch and returns nil.
//
// The deadlines are in the database rather than in timers in memory, so none is lost when
// the service stops. Those that are reached in the meantime are published late, after the
// next start. The same applies while Kafka is unavailable.
//
// The service needs no separate outbox. An outbox ensures that a change to the data and
// the event about it are either both saved or neither. Here, there is no such change: that
// a deadline has been reached follows from the time alone, and the deadline itself is all
// that is needed to publish the event.
func (t *timekeeper) publishDeadlines(ctx context.Context, brokers []string) error {
	producer, err := outbox.NewProducer(brokers)
	if err != nil {
		return err
	}
	defer producer.Close()

	for ctx.Err() == nil {
		published, err := t.publishDueDeadlines(ctx, producer)
		if err != nil {
			slog.Error("publishing deadlines", "error", err)
		}
		if len(published) == publishBatchSize {
			// There are, in all likelihood, more deadlines that are due.
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(pollInterval):
		}
	}
	return nil
}

// publishDueDeadlines publishes the events about the deadlines that are due, and deletes
// these deadlines once Kafka has acknowledged the events. It returns the deadlines
// published.
//
// The deadlines are locked in the meantime. If several instances of the service run, the
// others wait, beginning with the deadline that has been due the longest. Therefore, no
// two instances publish the same deadline, and PickupWindowClosed of an order is never
// published before PickingDue.
func (t *timekeeper) publishDueDeadlines(ctx context.Context, producer *kgo.Client) ([]deadline, error) {
	// A batch that has been started is finished even when the service is shutting down.
	// Aborting it would publish the same events again after the restart.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), publishTimeout)
	defer cancel()

	var due []deadline
	err := pgx.BeginFunc(ctx, t.db, func(tx pgx.Tx) error {
		var err error
		due, err = findDueDeadlines(ctx, tx, publishBatchSize)
		if err != nil || len(due) == 0 {
			return err
		}
		if err := publish(ctx, producer, due); err != nil {
			return err
		}
		// Should the service crash here, the events are in Kafka, and will be published
		// again. As they have the same IDs, consumers recognize them as duplicates.
		return deleteDeadlines(ctx, tx, due)
	})
	if err != nil {
		return nil, err
	}
	for _, d := range due {
		slog.Info("deadline reached", "event_type", d.Type, "order_id", d.OrderID)
	}
	return due, nil
}

// publish sends the events about the deadlines to Kafka, and waits until it has
// acknowledged all of them.
func publish(ctx context.Context, producer *kgo.Client, due []deadline) error {
	records := make([]*kgo.Record, len(due))
	for i, d := range due {
		record, err := outbox.NewRecord(timekeeperTopic, string(d.OrderID), newDeadlineEvent(d), d.Origin.TraceParent)
		if err != nil {
			return err
		}
		records[i] = record
	}
	if err := producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return fmt.Errorf("producing to Kafka: %w", err)
	}
	return nil
}
