// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package trace

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestContinueKeepsValidTraceparent(t *testing.T) {
	tests := []struct {
		name     string
		received string
	}{
		{name: "sampled", received: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		{name: "not sampled", received: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := Continue(test.received); string(got) != test.received {
				t.Errorf("traceparent = %q, want %q", got, test.received)
			}
		})
	}
}

func TestContinueStartsNewTrace(t *testing.T) {
	tests := []struct {
		name     string
		received string
	}{
		{name: "missing", received: ""},
		{name: "malformed", received: "trace-1"},
		{name: "upper case", received: "00-4BF92F3577B34DA6A3CE929D0E0E4736-00F067AA0BA902B7-01"},
		{name: "trace ID of zeros", received: "00-00000000000000000000000000000000-00f067aa0ba902b7-01"},
		{name: "parent ID of zeros", received: "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"},
		{name: "forbidden version", received: "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		{name: "trailing characters", received: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-x"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			first, second := Continue(test.received), Continue(test.received)
			if string(first) == test.received || !isValid(string(first)) {
				t.Errorf("traceparent = %q, want a new, valid one", first)
			}
			if first == second {
				t.Errorf("both traces have the traceparent %q, want different ones", first)
			}
		})
	}
}

func TestContinueRecord(t *testing.T) {
	const received = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	eventType := kgo.RecordHeader{Key: "event_type", Value: []byte("OrderPlaced")}
	traceparent := kgo.RecordHeader{Key: "traceparent", Value: []byte(received)}

	if got := ContinueRecord(&kgo.Record{Headers: []kgo.RecordHeader{eventType, traceparent}}); got != received {
		t.Errorf("traceparent = %q, want %q", got, received)
	}
	if got := ContinueRecord(&kgo.Record{Headers: []kgo.RecordHeader{eventType}}); !isValid(string(got)) {
		t.Errorf("traceparent = %q, want a new, valid one", got)
	}
}
