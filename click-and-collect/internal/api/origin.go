// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package api

import (
	"errors"
	"net/http"

	"github.com/google/uuid"

	commonv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/common/v1"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/trace"
)

// CorrelationID ties together all events of one business process, across services.
type CorrelationID string

// CausationID identifies what directly caused an event.
type CausationID string

// Origin states which business process an event is part of, and what caused it.
type Origin struct {
	CorrelationID CorrelationID
	// CausationID is empty if the cause is unknown.
	CausationID CausationID
	// TraceParent is the position in the trace. Whereas the IDs above are part of the
	// event, it serves only tracing tools, and is passed on in a header.
	TraceParent trace.Parent
}

var errOriginInvalid = errors.New("invalid X-Correlation-Id or X-Request-Id header")

// ParseOrigin reads the origin of an event from the headers of the request that
// causes it. If the request does not belong to a correlation or a trace yet, a new one
// starts here.
func ParseOrigin(r *http.Request) (Origin, error) {
	correlationID := r.Header.Get("X-Correlation-Id")
	if correlationID == "" {
		correlationID = uuid.Must(uuid.NewV7()).String()
	}
	requestID := r.Header.Get("X-Request-Id")
	if !isValidID(correlationID) || !isValidID(requestID) {
		return Origin{}, errOriginInvalid
	}
	return Origin{
		CorrelationID: CorrelationID(correlationID),
		CausationID:   CausationID(requestID),
		TraceParent:   trace.Continue(r.Header.Get(trace.Header)),
	}, nil
}

// OriginFromEvent returns the origin of an event that is caused by another one, given
// the metadata and the traceparent of the latter. Both belong to the same correlation.
func OriginFromEvent(cause *commonv1.EventMetadata, traceParent trace.Parent) Origin {
	correlationID := cause.GetCorrelationId()
	if correlationID == "" {
		correlationID = uuid.Must(uuid.NewV7()).String()
	}
	return Origin{
		CorrelationID: CorrelationID(correlationID),
		CausationID:   CausationID(cause.GetEventId()),
		TraceParent:   traceParent,
	}
}

// maxIDLength is the maximum length of an ID received in a header. The IDs become
// part of the event, and one that is too large for Kafka would block the relay.
const maxIDLength = 128

// isValidID reports whether an ID received in a header can be part of an event. It
// must be printable ASCII, as Protobuf does not accept arbitrary bytes in a string.
func isValidID(id string) bool {
	for _, char := range []byte(id) {
		if char < ' ' || char > '~' {
			return false
		}
	}
	return len(id) <= maxIDLength
}
