// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/api"
	commonv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/common/v1"
	ordersv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/orders/v1"
	timekeeperv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/timekeeper/v1"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/outbox"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/trace"
)

// timekeeperTopic is the Kafka topic for all events about deadlines.
const timekeeperTopic outbox.Topic = "timekeeper"

// deadlineSchemaVersion is the version of the DeadlineEvent Protobuf schema.
const deadlineSchemaVersion = "1"

// eventType says which deadline of an order has been reached. All types share one
// schema.
type eventType string

const (
	// pickingDue is the latest time to begin to pick the order.
	pickingDue eventType = "PickingDue"
	// pickupWindowClosed is the end of the time in which the customer can collect the
	// order.
	pickupWindowClosed eventType = "PickupWindowClosed"
)

// newDeadlineEvent states that a deadline has been reached. For the same deadline, the
// event is always the same.
//
// It has no sequence number. An event about a deadline does not describe a change to an
// entity, so there is no version to state. Consumers recognize duplicates by the event ID,
// and outdated deadlines by the slot.
func newDeadlineEvent(d deadline) *timekeeperv1.DeadlineEvent {
	return &timekeeperv1.DeadlineEvent{
		Metadata: &commonv1.EventMetadata{
			EventId:       string(d.EventID),
			EventType:     string(d.Type),
			Version:       deadlineSchemaVersion,
			Timestamp:     timestamppb.New(d.DueAt),
			CorrelationId: string(d.Origin.CorrelationID),
			CausationId:   string(d.Origin.CausationID),
			Source:        name,
		},
		OrderId:   string(d.OrderID),
		SlotStart: timestamppb.New(d.Slot.start),
		SlotEnd:   timestamppb.New(d.Slot.end),
	}
}

// ordersTopic is the Kafka topic from which the service learns of the orders.
const ordersTopic outbox.Topic = "orders"

// orderEventType says what happened to an order. The orders service defines the types.
type orderEventType string

const (
	orderPlaced      orderEventType = "OrderPlaced"
	orderRescheduled orderEventType = "OrderRescheduled"
	orderCanceled    orderEventType = "OrderCanceled"
)

// orderEvent is the part of an event about an order that concerns the timekeeper.
type orderEvent struct {
	EventID      uuid.UUID
	Type         orderEventType
	OrderID      OrderID
	OrderVersion OrderVersion
	Slot         pickupSlot
	// Origin is that of the events that this one causes.
	Origin api.Origin
}

// parseOrderEvent decodes and validates an event about an order.
func parseOrderEvent(record *kgo.Record) (orderEvent, error) {
	var event ordersv1.OrderEvent
	if err := proto.Unmarshal(record.Value, &event); err != nil {
		return orderEvent{}, fmt.Errorf("decoding event: %w", err)
	}
	eventID, err := uuid.Parse(event.GetMetadata().GetEventId())
	if err != nil {
		return orderEvent{}, fmt.Errorf("invalid event ID: %w", err)
	}
	eventType, err := parseOrderEventType(event.GetMetadata().GetEventType())
	if err != nil {
		return orderEvent{}, err
	}
	slot, err := parseSlot(event.GetSlotStart(), event.GetSlotEnd())
	if err != nil {
		return orderEvent{}, err
	}
	if event.GetOrderId() == "" || event.GetMetadata().GetSequenceNo() < 1 {
		return orderEvent{}, errors.New("order ID and sequence number are required")
	}
	return orderEvent{
		EventID: eventID,
		Type:    eventType,
		OrderID: OrderID(event.GetOrderId()),
		// The orders service uses the version of the order as the sequence number.
		OrderVersion: OrderVersion(event.GetMetadata().GetSequenceNo()),
		Slot:         slot,
		Origin:       api.OriginFromEvent(event.GetMetadata(), trace.ContinueRecord(record)),
	}, nil
}

func parseOrderEventType(text string) (orderEventType, error) {
	switch eventType := orderEventType(text); eventType {
	case orderPlaced, orderRescheduled, orderCanceled:
		return eventType, nil
	default:
		return "", fmt.Errorf("unknown event type %q", text)
	}
}

func parseSlot(start, end *timestamppb.Timestamp) (pickupSlot, error) {
	// NB: a missing timestamp would otherwise be taken for the year 1970, and the
	// deadlines for long past.
	if err := errors.Join(start.CheckValid(), end.CheckValid()); err != nil {
		return pickupSlot{}, fmt.Errorf("invalid pickup slot: %w", err)
	}
	if !start.AsTime().Before(end.AsTime()) {
		return pickupSlot{}, fmt.Errorf("invalid pickup slot: %v is not before %v", start.AsTime(), end.AsTime())
	}
	return pickupSlot{start: start.AsTime(), end: end.AsTime()}, nil
}
