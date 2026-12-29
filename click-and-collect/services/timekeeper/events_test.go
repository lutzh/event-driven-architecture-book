// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/api"
	commonv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/common/v1"
	ordersv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/orders/v1"
)

// orderEventID is the ID of the event about the order in the tests.
var orderEventID = uuid.MustParse("00000000-0000-0000-0000-0000000000e1")

const traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// slotOne is a pickup slot of an hour.
var slotOne = pickupSlot{
	start: time.Date(2026, 5, 4, 15, 0, 0, 0, time.UTC),
	end:   time.Date(2026, 5, 4, 16, 0, 0, 0, time.UTC),
}

func validOrderEvent() *ordersv1.OrderEvent {
	return &ordersv1.OrderEvent{
		Metadata: &commonv1.EventMetadata{
			EventId: orderEventID.String(), EventType: "OrderPlaced", Version: "1", SequenceNo: 7,
			CorrelationId: "correlation-1", CausationId: "request-1",
		},
		OrderId:   "order-1",
		SlotStart: timestamppb.New(slotOne.start),
		SlotEnd:   timestamppb.New(slotOne.end),
	}
}

func newRecord(t *testing.T, event *ordersv1.OrderEvent) *kgo.Record {
	t.Helper()
	value, err := proto.Marshal(event)
	if err != nil {
		t.Fatalf("encoding event: %v", err)
	}
	return &kgo.Record{Value: value, Headers: []kgo.RecordHeader{{Key: "traceparent", Value: []byte(traceParent)}}}
}

func TestParseOrderEvent(t *testing.T) {
	for _, eventType := range []orderEventType{orderPlaced, orderRescheduled, orderCanceled} {
		t.Run(string(eventType), func(t *testing.T) {
			event := validOrderEvent()
			event.Metadata.EventType = string(eventType)
			got, err := parseOrderEvent(newRecord(t, event))
			if err != nil {
				t.Fatalf("parsing event: %v", err)
			}
			want := orderEvent{
				EventID: orderEventID, Type: eventType, OrderID: "order-1", OrderVersion: 7, Slot: slotOne,
				Origin: api.Origin{CorrelationID: "correlation-1", CausationID: api.CausationID(orderEventID.String()), TraceParent: traceParent},
			}
			if got != want {
				t.Errorf("event = %+v, want %+v", got, want)
			}
		})
	}
}

func TestParseOrderEventRejectsInvalidEvents(t *testing.T) {
	tests := []struct {
		name   string
		change func(*ordersv1.OrderEvent)
	}{
		{name: "missing metadata", change: func(e *ordersv1.OrderEvent) { e.Metadata = nil }},
		{name: "missing event ID", change: func(e *ordersv1.OrderEvent) { e.Metadata.EventId = "" }},
		{name: "event ID that is not a UUID", change: func(e *ordersv1.OrderEvent) { e.Metadata.EventId = "event-1" }},
		{name: "missing sequence number", change: func(e *ordersv1.OrderEvent) { e.Metadata.SequenceNo = 0 }},
		{name: "missing event type", change: func(e *ordersv1.OrderEvent) { e.Metadata.EventType = "" }},
		{name: "unknown event type", change: func(e *ordersv1.OrderEvent) { e.Metadata.EventType = "OrderShipped" }},
		{name: "missing order ID", change: func(e *ordersv1.OrderEvent) { e.OrderId = "" }},
		{name: "missing start of the slot", change: func(e *ordersv1.OrderEvent) { e.SlotStart = nil }},
		{name: "missing end of the slot", change: func(e *ordersv1.OrderEvent) { e.SlotEnd = nil }},
		{name: "slot that ends before it starts", change: func(e *ordersv1.OrderEvent) { e.SlotStart, e.SlotEnd = e.SlotEnd, e.SlotStart }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			event := validOrderEvent()
			test.change(event)
			if _, err := parseOrderEvent(newRecord(t, event)); err == nil {
				t.Error("invalid event was accepted")
			}
		})
	}
	t.Run("not a Protobuf message", func(t *testing.T) {
		if _, err := parseOrderEvent(&kgo.Record{Value: []byte("{}")}); err == nil {
			t.Error("invalid event was accepted")
		}
	})
}
