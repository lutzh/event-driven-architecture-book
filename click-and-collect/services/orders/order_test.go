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

var (
	noon = hourly.newSlot(time.Date(2026, 5, 4, 12, 0, 0, 0, time.UTC))
	one  = hourly.newSlot(time.Date(2026, 5, 4, 13, 0, 0, 0, time.UTC))
)

func TestRescheduleOrder(t *testing.T) {
	tests := []struct {
		name        string
		status      orderStatus
		slot        pickupSlot
		wantVersion Version
		wantErr     error
	}{
		{name: "different slot leads to a new version", status: statusPlaced, slot: one, wantVersion: 4},
		{name: "same slot changes nothing", status: statusPlaced, slot: noon, wantVersion: 3},
		{name: "canceled order cannot be rescheduled", status: statusCanceled, slot: one, wantErr: errOrderCanceled},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			current := order{Status: test.status, Slot: noon, Version: 3}
			got, err := current.reschedule(test.slot)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("error = %v, want %v", err, test.wantErr)
			}
			if test.wantErr != nil {
				return
			}
			if got.Slot != test.slot || got.Version != test.wantVersion || got.Status != statusPlaced {
				t.Errorf("slot, version, status = %v, %d, %s, want %v, %d, %s",
					got.Slot, got.Version, got.Status, test.slot, test.wantVersion, statusPlaced)
			}
		})
	}
}

func TestCancelOrder(t *testing.T) {
	tests := []struct {
		name        string
		status      orderStatus
		wantVersion Version
	}{
		{name: "cancellation leads to a new version", status: statusPlaced, wantVersion: 4},
		{name: "canceling again changes nothing", status: statusCanceled, wantVersion: 3},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := order{Status: test.status, Slot: noon, Version: 3}.cancel()
			if got.Status != statusCanceled || got.Version != test.wantVersion || got.Slot != noon {
				t.Errorf("status, version, slot = %s, %d, %v, want %s, %d, %v",
					got.Status, got.Version, got.Slot, statusCanceled, test.wantVersion, noon)
			}
		})
	}
}

func TestEstimatedTotal(t *testing.T) {
	milk := product{UnitPrice: 129}
	apples := product{UnitPrice: 299, Weighed: true}
	tests := []struct {
		name  string
		lines []orderLine
		want  MoneyCents
	}{
		{name: "pieces", lines: []orderLine{{Product: milk, Quantity: 2}}, want: 258},
		{name: "weighed goods are priced per kilogram", lines: []orderLine{{Product: apples, Quantity: 2000}}, want: 598},
		{name: "half a cent or more is rounded up", lines: []orderLine{{Product: apples, Quantity: 500}}, want: 150},     // 149.5
		{name: "less than half a cent is rounded down", lines: []orderLine{{Product: apples, Quantity: 750}}, want: 224}, // 224.25
		{name: "largest quantity does not overflow", lines: []orderLine{{Product: milk, Quantity: 1<<31 - 1}}, want: 277025390463},
		{name: "sum of all lines", lines: []orderLine{{Product: milk, Quantity: 2}, {Product: apples, Quantity: 750}}, want: 482},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := (order{Lines: test.lines}).estimatedTotal(); got != test.want {
				t.Errorf("total = %d, want %d", got, test.want)
			}
		})
	}
}
