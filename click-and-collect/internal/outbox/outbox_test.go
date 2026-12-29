// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package outbox

import (
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/common/v1"
	customersv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/customers/v1"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/trace"
)

const traceParent trace.Parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func validEvent() *customersv1.CustomerEvent {
	return &customersv1.CustomerEvent{
		Metadata: &commonv1.EventMetadata{
			EventId: "event-1", EventType: "CustomerRegistered", Version: "1", SequenceNo: 1,
		},
		CustomerId: "customer-1",
	}
}

func TestNewMessageDerivesHeadersFromEvent(t *testing.T) {
	event := validEvent()
	m, err := newMessage("customers", "customer-1", event, traceParent)
	if err != nil {
		t.Fatalf("creating message: %v", err)
	}
	if m.eventType != "CustomerRegistered" || m.schemaName != "customers.v1.CustomerEvent" || m.schemaVersion != "1" {
		t.Errorf("headers = %q, %q, %q", m.eventType, m.schemaName, m.schemaVersion)
	}
	if m.traceParent != traceParent {
		t.Errorf("traceparent = %q, want %q", m.traceParent, traceParent)
	}

	var decoded customersv1.CustomerEvent
	if err := proto.Unmarshal(m.value, &decoded); err != nil {
		t.Fatalf("decoding event: %v", err)
	}
	if !proto.Equal(&decoded, event) {
		t.Errorf("decoded event = %v, want %v", &decoded, event)
	}

	// Consumers may decode only the metadata, whatever the event's schema is.
	var metadataOnly commonv1.MetadataOnly
	if err := proto.Unmarshal(m.value, &metadataOnly); err != nil {
		t.Fatalf("decoding metadata: %v", err)
	}
	if !proto.Equal(metadataOnly.GetMetadata(), event.GetMetadata()) {
		t.Errorf("metadata = %v, want %v", metadataOnly.GetMetadata(), event.GetMetadata())
	}
}

func TestNewMessageRejectsIncompleteEvents(t *testing.T) {
	tests := []struct {
		name   string
		topic  Topic
		key    string
		change func(*customersv1.CustomerEvent)
	}{
		{name: "missing topic", key: "k", change: func(e *customersv1.CustomerEvent) {}},
		{name: "missing key", topic: "t", change: func(e *customersv1.CustomerEvent) {}},
		{name: "missing metadata", topic: "t", key: "k", change: func(e *customersv1.CustomerEvent) { e.Metadata = nil }},
		{name: "missing event ID", topic: "t", key: "k", change: func(e *customersv1.CustomerEvent) { e.Metadata.EventId = "" }},
		{name: "missing event type", topic: "t", key: "k", change: func(e *customersv1.CustomerEvent) { e.Metadata.EventType = "" }},
		{name: "missing schema version", topic: "t", key: "k", change: func(e *customersv1.CustomerEvent) { e.Metadata.Version = "" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			event := validEvent()
			test.change(event)
			if _, err := newMessage(test.topic, test.key, event, traceParent); err == nil {
				t.Error("incomplete event was accepted")
			}
		})
	}
}

func TestStoreRejectsMissingSequenceNumber(t *testing.T) {
	event := validEvent()
	event.Metadata.SequenceNo = 0
	// The event is rejected before the transaction is used, so none is needed.
	if err := Store(t.Context(), nil, "customers", "customer-1", event, traceParent); err == nil {
		t.Error("event without sequence number was accepted")
	}
}

func TestNewMessageRejectsMissingTraceparent(t *testing.T) {
	if _, err := newMessage("customers", "customer-1", validEvent(), ""); err == nil {
		t.Error("event without traceparent was accepted")
	}
}
