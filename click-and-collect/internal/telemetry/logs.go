// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package telemetry

import (
	"context"
	"log/slog"
	"reflect"
)

// basicTypes passes log entries on to another handler, and converts attributes of
// distinct types, such as an OrderID, to the string or the number on which they are
// based. The OpenTelemetry handler does not recognize them, and would send the text
// "unhandled: (main.OrderID) …" instead.
type basicTypes struct {
	slog.Handler
}

func (h basicTypes) Handle(ctx context.Context, record slog.Record) error {
	converted := slog.NewRecord(record.Time, record.Level, record.Message, record.PC)
	record.Attrs(func(attr slog.Attr) bool {
		converted.AddAttrs(toBasicType(attr))
		return true
	})
	return h.Handler.Handle(ctx, converted)
}

func (h basicTypes) WithAttrs(attrs []slog.Attr) slog.Handler {
	converted := make([]slog.Attr, len(attrs))
	for i, attr := range attrs {
		converted[i] = toBasicType(attr)
	}
	return basicTypes{h.Handler.WithAttrs(converted)}
}

func (h basicTypes) WithGroup(name string) slog.Handler {
	return basicTypes{h.Handler.WithGroup(name)}
}

// toBasicType leaves alone what slog itself recognizes, as well as errors, which the
// OpenTelemetry handler treats in a special way.
func toBasicType(attr slog.Attr) slog.Attr {
	if attr.Value.Kind() != slog.KindAny {
		return attr
	}
	if _, isError := attr.Value.Any().(error); isError {
		return attr
	}
	value := reflect.ValueOf(attr.Value.Any())
	switch {
	case value.Kind() == reflect.String:
		return slog.String(attr.Key, value.String())
	case value.CanInt():
		return slog.Int64(attr.Key, value.Int())
	default:
		return attr
	}
}
