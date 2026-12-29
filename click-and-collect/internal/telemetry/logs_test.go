// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package telemetry

import (
	"errors"
	"log/slog"
	"testing"
)

func TestToBasicType(t *testing.T) {
	type orderID string
	type version int64
	failure := errors.New("failure")
	tests := []struct {
		name  string
		value any
		want  slog.Value
	}{
		{name: "type based on a string", value: orderID("order-1"), want: slog.StringValue("order-1")},
		{name: "type based on a number", value: version(2), want: slog.Int64Value(2)},
		{name: "string stays as it is", value: "text", want: slog.StringValue("text")},
		{name: "error stays an error", value: failure, want: slog.AnyValue(failure)},
		{name: "nil stays as it is", value: nil, want: slog.AnyValue(nil)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := toBasicType(slog.Any("key", test.value))
			if got.Key != "key" || !got.Value.Equal(test.want) {
				t.Errorf("attribute = %v (%v), want %v (%v)", got, got.Value.Kind(), test.want, test.want.Kind())
			}
		})
	}
}
