// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

// Package trace propagates the trace context, as defined by the W3C in
// https://www.w3.org/TR/trace-context/, from HTTP requests to events, and from one
// event to the next. Tracing tools use it to show what belongs together.
//
// The services do not record any trace data themselves. They therefore pass the
// traceparent on unmodified: a parent ID of their own would refer to an operation of
// which no tracing tool knows, and the trace would appear broken.
package trace

import (
	"crypto/rand"
	"fmt"
	"regexp"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Header is the name of the header that contains the traceparent, both in HTTP
// requests and in Kafka records.
const Header = "traceparent"

// Parent is a valid traceparent, for example
// "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01". Its parts are the
// version of the format, the trace ID, the parent ID, and the trace flags.
type Parent string

// Continue returns the traceparent received in a header. If it is missing or invalid,
// a new trace starts here.
//
// An invalid traceparent is not an error, as the specification demands that it be
// ignored. Tracing merely observes the application, and must not cause it to reject
// a request or an event.
func Continue(received string) Parent {
	if !isValid(received) {
		return start()
	}
	return Parent(received)
}

// ContinueRecord returns the traceparent of the event in a Kafka record. As with
// Continue, a new trace starts here if it is missing or invalid.
func ContinueRecord(record *kgo.Record) Parent {
	for _, header := range record.Headers {
		if header.Key == Header {
			return Continue(string(header.Value))
		}
	}
	return start()
}

// format matches version 00, which is the only one so far.
var format = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`)

// An ID that consists only of zeros is invalid.
var (
	noTraceID  = strings.Repeat("0", 32)
	noParentID = strings.Repeat("0", 16)
)

func isValid(traceparent string) bool {
	if !format.MatchString(traceparent) {
		return false
	}
	parts := strings.Split(traceparent, "-")
	return parts[1] != noTraceID && parts[2] != noParentID
}

// start returns the traceparent of a new trace. The flags are 00, which states that
// no trace data has been recorded so far.
func start() Parent {
	var traceID [16]byte
	var parentID [8]byte
	// rand.Read never returns an error. Without random numbers, the program crashes.
	rand.Read(traceID[:])
	rand.Read(parentID[:])
	return Parent(fmt.Sprintf("00-%x-%x-00", traceID, parentID))
}
