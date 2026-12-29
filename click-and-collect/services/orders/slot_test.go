// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"errors"
	"testing"
	"time"
)

// hourly are the rules that apply by default.
var hourly = slotRules{duration: time.Hour, minNotice: 2 * time.Hour, maxNotice: 2 * 24 * time.Hour}

// demo are rules with which an order is due within minutes.
var demo = slotRules{duration: 2 * time.Minute, minNotice: time.Minute, maxNotice: time.Hour}

func TestReadSlotRules(t *testing.T) {
	tests := []struct {
		name                           string
		duration, minNotice, maxNotice string
		want                           slotRules
		wantErr                        bool
	}{
		{name: "defaults", want: hourly},
		{name: "short times for a demonstration", duration: "2m", minNotice: "1m", maxNotice: "1h", want: demo},
		{name: "no notice at all", minNotice: "0s", want: slotRules{duration: time.Hour, maxNotice: 2 * 24 * time.Hour}},
		{name: "malformed duration is rejected", duration: "2", wantErr: true},
		{name: "duration of zero is rejected", duration: "0s", wantErr: true},
		{name: "duration that does not divide a day is rejected", duration: "7m", wantErr: true},
		{name: "negative notice is rejected", minNotice: "-1h", wantErr: true},
		{name: "maximum notice that leaves no slot is rejected", maxNotice: "2h", wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("SLOT_DURATION", test.duration)
			t.Setenv("SLOT_MIN_NOTICE", test.minNotice)
			t.Setenv("SLOT_MAX_NOTICE", test.maxNotice)
			got, err := readSlotRules()
			if (err != nil) != test.wantErr {
				t.Fatalf("error = %v, wantErr = %v", err, test.wantErr)
			}
			if got != test.want {
				t.Errorf("rules = %+v, want %+v", got, test.want)
			}
		})
	}
}

func TestSlotAt(t *testing.T) {
	now := time.Date(2026, 5, 4, 9, 30, 0, 0, time.UTC)
	berlin := time.FixedZone("CEST", 2*60*60)
	tests := []struct {
		name      string
		rules     slotRules
		start     time.Time
		wantStart time.Time
		wantEnd   time.Time
		wantErr   error
	}{
		{name: "slot after the notice period is valid", rules: hourly, start: time.Date(2026, 5, 4, 12, 0, 0, 0, time.UTC),
			wantStart: time.Date(2026, 5, 4, 12, 0, 0, 0, time.UTC), wantEnd: time.Date(2026, 5, 4, 13, 0, 0, 0, time.UTC)},
		{name: "start in another time zone is converted to UTC", rules: hourly, start: time.Date(2026, 5, 4, 14, 0, 0, 0, berlin),
			wantStart: time.Date(2026, 5, 4, 12, 0, 0, 0, time.UTC), wantEnd: time.Date(2026, 5, 4, 13, 0, 0, 0, time.UTC)},
		{name: "last slot is valid", rules: hourly, start: time.Date(2026, 5, 6, 9, 0, 0, 0, time.UTC),
			wantStart: time.Date(2026, 5, 6, 9, 0, 0, 0, time.UTC), wantEnd: time.Date(2026, 5, 6, 10, 0, 0, 0, time.UTC)},
		{name: "short slot within the hour is valid", rules: demo, start: time.Date(2026, 5, 4, 9, 32, 0, 0, time.UTC),
			wantStart: time.Date(2026, 5, 4, 9, 32, 0, 0, time.UTC), wantEnd: time.Date(2026, 5, 4, 9, 34, 0, 0, time.UTC)},
		{name: "start between two slots is rejected", rules: hourly, start: time.Date(2026, 5, 4, 12, 15, 0, 0, time.UTC), wantErr: errBadRequest},
		{name: "slot without sufficient notice is rejected", rules: hourly, start: time.Date(2026, 5, 4, 11, 0, 0, 0, time.UTC), wantErr: errBadRequest},
		{name: "slot in the past is rejected", rules: hourly, start: time.Date(2026, 5, 3, 12, 0, 0, 0, time.UTC), wantErr: errBadRequest},
		{name: "slot too far in the future is rejected", rules: hourly, start: time.Date(2026, 5, 6, 10, 0, 0, 0, time.UTC), wantErr: errBadRequest},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := test.rules.slotAt(test.start, now)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("error = %v, want %v", err, test.wantErr)
			}
			if got.start != test.wantStart || got.end != test.wantEnd {
				t.Errorf("slot = %v to %v, want %v to %v", got.start, got.end, test.wantStart, test.wantEnd)
			}
		})
	}
}

func TestEarliestSlotCanBeChosen(t *testing.T) {
	tests := []struct {
		name  string
		rules slotRules
		now   time.Time
		want  time.Time
	}{
		{name: "notice period ends within an hour", rules: hourly, now: time.Date(2026, 5, 4, 9, 30, 0, 0, time.UTC), want: time.Date(2026, 5, 4, 12, 0, 0, 0, time.UTC)},
		{name: "notice period ends on the hour", rules: hourly, now: time.Date(2026, 5, 4, 9, 0, 0, 0, time.UTC), want: time.Date(2026, 5, 4, 11, 0, 0, 0, time.UTC)},
		{name: "notice period ends on the following day", rules: hourly, now: time.Date(2026, 5, 4, 22, 1, 0, 0, time.UTC), want: time.Date(2026, 5, 5, 1, 0, 0, 0, time.UTC)},
		{name: "short slots start within minutes", rules: demo, now: time.Date(2026, 5, 4, 9, 30, 0, 0, time.UTC), want: time.Date(2026, 5, 4, 9, 32, 0, 0, time.UTC)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := test.rules.earliestSlot(test.now)
			if got.start != test.want {
				t.Errorf("start = %v, want %v", got.start, test.want)
			}
			chosen, err := test.rules.slotAt(got.start, test.now)
			if err != nil {
				t.Errorf("earliest slot cannot be chosen: %v", err)
			}
			if chosen != got {
				t.Errorf("chosen slot = %v, want %v", chosen, got)
			}
		})
	}
}
