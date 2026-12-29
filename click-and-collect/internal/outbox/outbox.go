// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

// Package outbox implements the transactional outbox pattern.
//
// A service that writes to its database and then publishes to Kafka can crash in
// between, and the event is lost. Publishing first is no better: the database
// write can still fail, and the event reports something that never happened.
//
// With an outbox, Store writes the event to a table in the same transaction as
// the data it is about, so either both are saved or neither is. RunRelay then
// moves the events from the table to Kafka.
//
// Delivery is at least once: if the relay crashes after Kafka has accepted the
// events, but before their deletion from the table is committed, they are
// published again. Consumers must therefore detect duplicates by the event ID.
package outbox

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/common/v1"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/trace"
)

// Topic is the name of a Kafka topic.
type Topic string

// Names of the Kafka record headers. They let consumers decide how to handle, or
// whether to skip, an event without decoding its value. In addition, every record has
// the header trace.Header.
const (
	HeaderEventType     = "event_type"
	HeaderSchemaName    = "schema_name"
	HeaderSchemaVersion = "schema_version"
)

// Event is a Protobuf message that carries the shared event metadata.
type Event interface {
	proto.Message
	GetMetadata() *commonv1.EventMetadata
}

// Store writes event to the outbox table as part of tx. It is published to topic
// after tx commits, and never if tx rolls back. The traceParent is that of the request
// or the event that caused this one.
//
// INVARIANT: the events of one entity are published in the order in which they
// were stored only if their transactions run one after the other. Callers ensure
// that by changing the entity's row, which locks it, before they call Store.
func Store(ctx context.Context, tx pgx.Tx, topic Topic, key string, event Event, traceParent trace.Parent) error {
	if event.GetMetadata().GetSequenceNo() < 1 {
		return errors.New("sequence number must be positive")
	}
	m, err := newMessage(topic, key, event, traceParent)
	if err != nil {
		return fmt.Errorf("creating outbox message: %w", err)
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox (topic, key, event_type, schema_name, schema_version, traceparent, value)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		m.topic, m.key, m.eventType, m.schemaName, m.schemaVersion, m.traceParent, m.value)
	if err != nil {
		return fmt.Errorf("inserting into outbox: %w", err)
	}
	return nil
}

// NewRecord returns event as a Kafka record, in the same format in which the relay
// publishes it. It is meant for a service that does without the relay, because it stores
// the events to publish in a table of its own.
func NewRecord(topic Topic, key string, event Event, traceParent trace.Parent) (*kgo.Record, error) {
	m, err := newMessage(topic, key, event, traceParent)
	if err != nil {
		return nil, fmt.Errorf("creating Kafka record: %w", err)
	}
	return m.record(), nil
}

// message is a row of the outbox table, without its ID.
type message struct {
	topic         Topic
	key           string
	eventType     string
	schemaName    string
	schemaVersion string
	traceParent   trace.Parent
	value         []byte
}

// newMessage encodes event. The headers that describe the event are derived from the
// event itself, so they cannot contradict it.
func newMessage(topic Topic, key string, event Event, traceParent trace.Parent) (message, error) {
	metadata := event.GetMetadata()
	switch {
	case topic == "":
		return message{}, errors.New("topic is required")
	case key == "":
		// Kafka orders events only within a partition, and the key selects the
		// partition. Without a key, the events of an entity could be reordered.
		return message{}, errors.New("key is required")
	case metadata.GetEventId() == "":
		return message{}, errors.New("event ID is required")
	case metadata.GetEventType() == "":
		return message{}, errors.New("event type is required")
	case metadata.GetVersion() == "":
		return message{}, errors.New("schema version is required")
	case traceParent == "":
		return message{}, errors.New("traceparent is required")
	}
	value, err := proto.Marshal(event)
	if err != nil {
		return message{}, fmt.Errorf("encoding event: %w", err)
	}
	return message{
		topic:         topic,
		key:           key,
		eventType:     metadata.GetEventType(),
		schemaName:    string(event.ProtoReflect().Descriptor().FullName()),
		schemaVersion: metadata.GetVersion(),
		traceParent:   traceParent,
		value:         value,
	}, nil
}

// record returns the message as a Kafka record.
func (m message) record() *kgo.Record {
	return &kgo.Record{
		Topic: string(m.topic),
		Key:   []byte(m.key),
		Value: m.value,
		Headers: []kgo.RecordHeader{
			{Key: HeaderEventType, Value: []byte(m.eventType)},
			{Key: HeaderSchemaName, Value: []byte(m.schemaName)},
			{Key: HeaderSchemaVersion, Value: []byte(m.schemaVersion)},
			{Key: trace.Header, Value: []byte(m.traceParent)},
		},
	}
}
