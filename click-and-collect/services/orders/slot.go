// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"errors"
	"fmt"
	"time"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/config"
)

// pickupSlot is the period in which the customer collects the order. Both times are in
// UTC.
type pickupSlot struct {
	start time.Time
	end   time.Time
}

// slotRules determine which pickup slots customers can choose. The slots follow one
// another without a gap, beginning at midnight UTC.
//
// They are set once, and stay the same for the lifetime of the store. They are
// configurable only so that short times can be set for tests and demonstrations.
type slotRules struct {
	// duration is the length of a slot.
	duration time.Duration
	// minNotice is the time that the store needs to prepare an order.
	minNotice time.Duration
	// maxNotice is how far in advance a slot can be chosen.
	maxNotice time.Duration
}

// readSlotRules reads the rules from the configuration.
func readSlotRules() (slotRules, error) {
	duration, durationErr := config.Duration("SLOT_DURATION", time.Hour)
	minNotice, minNoticeErr := config.Duration("SLOT_MIN_NOTICE", 2*time.Hour)
	maxNotice, maxNoticeErr := config.Duration("SLOT_MAX_NOTICE", 2*24*time.Hour)
	if err := errors.Join(durationErr, minNoticeErr, maxNoticeErr); err != nil {
		return slotRules{}, err
	}
	return newSlotRules(duration, minNotice, maxNotice)
}

// newSlotRules checks that the rules are the same every day, and that there is always a
// slot to choose.
func newSlotRules(duration, minNotice, maxNotice time.Duration) (slotRules, error) {
	const day = 24 * time.Hour
	switch {
	case duration < time.Minute || day%duration != 0:
		return slotRules{}, fmt.Errorf("slot duration %v: must be at least a minute, and divide a day evenly", duration)
	case minNotice < 0:
		return slotRules{}, fmt.Errorf("minimum notice %v: must not be negative", minNotice)
	case maxNotice < minNotice+duration:
		return slotRules{}, fmt.Errorf("maximum notice %v: must exceed the minimum notice by at least one slot", maxNotice)
	}
	return slotRules{duration: duration, minNotice: minNotice, maxNotice: maxNotice}, nil
}

// slotAt returns the slot that begins at start, provided that customers can choose it
// at the time now.
func (rules slotRules) slotAt(start, now time.Time) (pickupSlot, error) {
	earliest, latest := now.Add(rules.minNotice), now.Add(rules.maxNotice)
	if start.Before(earliest) || start.After(latest) {
		return pickupSlot{}, fmt.Errorf("%w: the slot must start between %s and %s",
			errBadRequest, earliest.UTC().Format(time.RFC3339), latest.UTC().Format(time.RFC3339))
	}
	if !start.Equal(start.Truncate(rules.duration)) {
		return pickupSlot{}, fmt.Errorf("%w: no slot starts at %s", errBadRequest, start.Format(time.RFC3339))
	}
	return rules.newSlot(start), nil
}

// earliestSlot returns the first slot that customers can choose at the time now.
func (rules slotRules) earliestSlot(now time.Time) pickupSlot {
	earliest := now.Add(rules.minNotice)
	start := earliest.Truncate(rules.duration)
	if start.Before(earliest) {
		start = start.Add(rules.duration)
	}
	return rules.newSlot(start)
}

// newSlot returns the slot that begins at start, without checking whether customers can
// choose it.
func (rules slotRules) newSlot(start time.Time) pickupSlot {
	return pickupSlot{start: start.UTC(), end: start.UTC().Add(rules.duration)}
}
