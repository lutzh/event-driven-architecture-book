// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/api"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/config"
)

// OrderID identifies an order. It is assigned by the orders service.
type OrderID string

// OrderVersion counts the changes of an order, starting at 1. It is assigned by the
// orders service.
type OrderVersion int64

// EventID identifies an event, whether consumed or published.
type EventID string

// pickupSlot is the period in which the customer collects the order. Both times are in
// UTC.
type pickupSlot struct {
	start time.Time
	end   time.Time
}

// deadline is a point in time at which an event about an order is to be published.
type deadline struct {
	OrderID OrderID
	Type    eventType
	DueAt   time.Time
	Slot    pickupSlot
	// OrderVersion is the version of the order from which the deadline follows.
	OrderVersion OrderVersion
	// EventID is the ID of the event to publish.
	EventID EventID
	Origin  api.Origin
}

// deadlineRules determine the deadlines that follow from a pickup slot.
type deadlineRules struct {
	// leadTime is how long before the slot the store must begin to pick an order.
	leadTime time.Duration
	// gracePeriod is how long after the slot the customer can still collect the order.
	gracePeriod time.Duration
}

// readDeadlineRules reads the rules from the configuration.
func readDeadlineRules() (deadlineRules, error) {
	leadTime, leadTimeErr := config.Duration("PICKING_LEAD_TIME", time.Hour)
	gracePeriod, gracePeriodErr := config.Duration("PICKUP_GRACE_PERIOD", 15*time.Minute)
	if err := errors.Join(leadTimeErr, gracePeriodErr); err != nil {
		return deadlineRules{}, err
	}
	if leadTime < 0 || gracePeriod < 0 {
		return deadlineRules{}, fmt.Errorf("lead time %v and grace period %v: must not be negative", leadTime, gracePeriod)
	}
	return deadlineRules{leadTime: leadTime, gracePeriod: gracePeriod}, nil
}

// deadlinesAfter returns the deadlines that follow from an event about an order. The
// same event always results in the same deadlines, down to the IDs of their events.
func (rules deadlineRules) deadlinesAfter(event orderEvent) []deadline {
	return []deadline{
		newDeadline(event, pickingDue, event.Slot.start.Add(-rules.leadTime)),
		newDeadline(event, pickupWindowClosed, event.Slot.end.Add(rules.gracePeriod)),
	}
}

func newDeadline(event orderEvent, eventType eventType, dueAt time.Time) deadline {
	return deadline{
		OrderID:      event.OrderID,
		Type:         eventType,
		DueAt:        dueAt,
		Slot:         event.Slot,
		OrderVersion: event.OrderVersion,
		EventID:      deriveEventID(event.EventID, eventType),
		Origin:       event.Origin,
	}
}

// deriveEventID returns the ID of the event of type eventType that is caused by the event
// cause. It is a hash of the two.
//
// Were it a random ID instead, a duplicate of an event about an order could cause a second
// event about the same deadline, which consumers could not recognize as a duplicate.
func deriveEventID(cause uuid.UUID, eventType eventType) EventID {
	return EventID(uuid.NewSHA1(cause, []byte(eventType)).String())
}

// saveDeadline saves a deadline, and replaces the previous one of the same type, unless
// that follows from a newer version of the order.
//
// NB: Kafka delivers the events about an order in the correct order, but an older one may
// still be processed after a newer one. When a partition is assigned to another instance
// of the service, the previous one may not have finished yet. Without the condition, the
// new deadline would be lost for good.
//
// The condition does not cover an order whose deadlines have been deleted because it has
// been canceled. In the same situation, they would be saved again, and published. That is
// harmless: consumers must ignore the deadlines of a canceled order in any case, as the
// cancellation may overtake an event about a deadline.
func saveDeadline(ctx context.Context, tx pgx.Tx, d deadline) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO deadlines (order_id, event_type, due_at, slot_start, slot_end, order_version,
		                        event_id, correlation_id, causation_id, traceparent)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		 ON CONFLICT (order_id, event_type) DO UPDATE SET
		     due_at = excluded.due_at, slot_start = excluded.slot_start, slot_end = excluded.slot_end,
		     order_version = excluded.order_version, event_id = excluded.event_id,
		     correlation_id = excluded.correlation_id, causation_id = excluded.causation_id,
		     traceparent = excluded.traceparent
		 WHERE deadlines.order_version <= excluded.order_version`,
		d.OrderID, d.Type, d.DueAt, d.Slot.start, d.Slot.end, d.OrderVersion,
		d.EventID, d.Origin.CorrelationID, d.Origin.CausationID, d.Origin.TraceParent)
	if err != nil {
		return fmt.Errorf("saving deadline: %w", err)
	}
	return nil
}

// deleteDeadlinesOfOrder deletes the deadlines of an order that has been canceled.
func deleteDeadlinesOfOrder(ctx context.Context, tx pgx.Tx, id OrderID) error {
	if _, err := tx.Exec(ctx, `DELETE FROM deadlines WHERE order_id = $1`, id); err != nil {
		return fmt.Errorf("deleting deadlines of order: %w", err)
	}
	return nil
}

// findDueDeadlines returns the deadlines that have been reached, beginning with the
// oldest, and locks them until the end of the transaction. There are at most limit.
//
// The time is that of the database, so that all instances of the service agree on it.
func findDueDeadlines(ctx context.Context, tx pgx.Tx, limit int) ([]deadline, error) {
	rows, err := tx.Query(ctx,
		`SELECT order_id, event_type, due_at, slot_start, slot_end, order_version,
		        event_id, correlation_id, causation_id, traceparent
		 FROM deadlines WHERE due_at <= now() ORDER BY due_at LIMIT $1 FOR UPDATE`, limit)
	if err != nil {
		return nil, fmt.Errorf("querying deadlines: %w", err)
	}
	due, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (deadline, error) {
		var d deadline
		err := row.Scan(&d.OrderID, &d.Type, &d.DueAt, &d.Slot.start, &d.Slot.end, &d.OrderVersion,
			&d.EventID, &d.Origin.CorrelationID, &d.Origin.CausationID, &d.Origin.TraceParent)
		return d, err
	})
	if err != nil {
		return nil, fmt.Errorf("reading deadlines: %w", err)
	}
	return due, nil
}

// deleteDeadlines deletes deadlines whose events have been published. They are identified
// by the event ID, which differs from that of a new deadline for the same order.
func deleteDeadlines(ctx context.Context, tx pgx.Tx, published []deadline) error {
	ids := make([]EventID, len(published))
	for i, d := range published {
		ids[i] = d.EventID
	}
	if _, err := tx.Exec(ctx, `DELETE FROM deadlines WHERE event_id = ANY($1)`, ids); err != nil {
		return fmt.Errorf("deleting published deadlines: %w", err)
	}
	return nil
}
