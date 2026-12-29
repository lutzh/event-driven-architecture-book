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
	customersv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/customers/v1"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/outbox"
)

// customersTopic is the Kafka topic for all events about customers.
const customersTopic outbox.Topic = "customers"

// customerSchemaVersion is the version of the CustomerEvent Protobuf schema.
const customerSchemaVersion = "1"

// eventType says what happened to a customer. All types share one schema.
type eventType string

const (
	customerRegistered    eventType = "CustomerRegistered"
	contactDetailsChanged eventType = "ContactDetailsChanged"
)

// newCustomerEvent describes what happened to c, with c being the state after the
// change.
func newCustomerEvent(eventType eventType, c customer, origin api.Origin) *customersv1.CustomerEvent {
	return &customersv1.CustomerEvent{
		Metadata: &commonv1.EventMetadata{
			EventId:       uuid.Must(uuid.NewV7()).String(),
			EventType:     string(eventType),
			Version:       customerSchemaVersion,
			SequenceNo:    int64(c.Version),
			Timestamp:     timestamppb.Now(),
			CorrelationId: string(origin.CorrelationID),
			CausationId:   string(origin.CausationID),
			Source:        name,
		},
		CustomerId: string(c.CustomerID),
		Name:       c.Name,
		Email:      c.Email,
	}
}
