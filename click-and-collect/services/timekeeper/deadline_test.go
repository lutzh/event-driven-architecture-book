// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
)

// defaultRules are the rules that apply by default.
var defaultRules = deadlineRules{leadTime: time.Hour, gracePeriod: 15 * time.Minute}

func TestReadDeadlineRules(t *testing.T) {
	tests := []struct {
		name                  string
		leadTime, gracePeriod string
		want                  deadlineRules
		wantErr               bool
	}{
		{name: "defaults", want: defaultRules},
		{name: "short times for a demonstration", leadTime: "1m", gracePeriod: "30s", want: deadlineRules{leadTime: time.Minute, gracePeriod: 30 * time.Second}},
		{name: "neither lead time nor grace period", leadTime: "0s", gracePeriod: "0s", want: deadlineRules{}},
		{name: "malformed lead time is rejected", leadTime: "1", wantErr: true},
		{name: "negative lead time is rejected", leadTime: "-1m", wantErr: true},
		{name: "negative grace period is rejected", gracePeriod: "-1m", wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("PICKING_LEAD_TIME", test.leadTime)
			t.Setenv("PICKUP_GRACE_PERIOD", test.gracePeriod)
			got, err := readDeadlineRules()
			if (err != nil) != test.wantErr {
				t.Fatalf("error = %v, wantErr = %v", err, test.wantErr)
			}
			if got != test.want {
				t.Errorf("rules = %+v, want %+v", got, test.want)
			}
		})
	}
}

func TestDeadlinesAfter(t *testing.T) {
	event := orderEvent{EventID: orderEventID, Type: orderPlaced, OrderID: "order-1", OrderVersion: 1, Slot: slotOne}
	got := defaultRules.deadlinesAfter(event)
	if len(got) != 2 {
		t.Fatalf("got %d deadlines, want 2", len(got))
	}
	if got[0].Type != pickingDue || !got[0].DueAt.Equal(slotOne.start.Add(-time.Hour)) {
		t.Errorf("first deadline = %s at %v, want %s an hour before the slot", got[0].Type, got[0].DueAt, pickingDue)
	}
	if got[1].Type != pickupWindowClosed || !got[1].DueAt.Equal(slotOne.end.Add(15*time.Minute)) {
		t.Errorf("second deadline = %s at %v, want %s 15 minutes after the slot", got[1].Type, got[1].DueAt, pickupWindowClosed)
	}
	if got[0].EventID == got[1].EventID {
		t.Errorf("both deadlines have the event ID %s, want different ones", got[0].EventID)
	}

	// This makes the processing of events idempotent.
	if again := defaultRules.deadlinesAfter(event); !reflect.DeepEqual(again, got) {
		t.Errorf("same event results in %+v, want %+v", again, got)
	}
	// Otherwise, consumers would take the deadlines of the new slot for duplicates.
	rescheduled := event
	rescheduled.EventID = uuid.MustParse("00000000-0000-0000-0000-0000000000e2")
	if other := defaultRules.deadlinesAfter(rescheduled); other[0].EventID == got[0].EventID {
		t.Errorf("different events result in the same event ID %s", got[0].EventID)
	}
}
