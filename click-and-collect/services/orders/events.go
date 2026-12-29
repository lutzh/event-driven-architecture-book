// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/api"
	commonv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/common/v1"
	ordersv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/orders/v1"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/outbox"
)

// ordersTopic is the Kafka topic for all events about orders.
const ordersTopic outbox.Topic = "orders"

// orderSchemaVersion is the version of the OrderEvent Protobuf schema.
const orderSchemaVersion = "1"

// eventType says what happened to an order. All types share one schema.
type eventType string

const (
	orderPlaced      eventType = "OrderPlaced"
	orderRescheduled eventType = "OrderRescheduled"
	orderCanceled    eventType = "OrderCanceled"
)

// newOrderEvent describes what happened to o, with o being the state after the change.
func newOrderEvent(eventType eventType, o order, origin api.Origin) *ordersv1.OrderEvent {
	return &ordersv1.OrderEvent{
		Metadata: &commonv1.EventMetadata{
			EventId:       uuid.Must(uuid.NewV7()).String(),
			EventType:     string(eventType),
			Version:       orderSchemaVersion,
			SequenceNo:    int64(o.Version),
			Timestamp:     timestamppb.Now(),
			CorrelationId: string(origin.CorrelationID),
			CausationId:   string(origin.CausationID),
			Source:        name,
		},
		OrderId:             string(o.OrderID),
		CustomerId:          string(o.CustomerID),
		Status:              string(o.Status),
		SlotStart:           timestamppb.New(o.Slot.start),
		SlotEnd:             timestamppb.New(o.Slot.end),
		EstimatedTotalCents: int64(o.estimatedTotal()),
		Lines:               newEventLines(o.Lines),
	}
}

func newEventLines(lines []orderLine) []*ordersv1.OrderLine {
	eventLines := make([]*ordersv1.OrderLine, len(lines))
	for i, line := range lines {
		eventLines[i] = &ordersv1.OrderLine{
			ProductId:      string(line.Product.ProductID),
			ProductName:    line.Product.Name,
			Quantity:       int32(line.Quantity),
			UnitPriceCents: int64(line.Product.UnitPrice),
			Weighed:        line.Product.Weighed,
		}
	}
	return eventLines
}
