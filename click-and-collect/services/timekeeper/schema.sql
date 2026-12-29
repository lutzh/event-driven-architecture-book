-- This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
-- may be lacking in other aspects that are not relevant to that goal.
--
-- Copyright (c) 2026 Lutz Huehnken
-- SPDX-License-Identifier: MIT

-- Creates the timekeeper service's database and table. Run it once with psql,
-- connected to any existing database (\connect is a psql command):
--
--   psql postgres://user:password@localhost:5432/postgres -f services/timekeeper/schema.sql

CREATE DATABASE timekeeper;
\connect timekeeper

-- The deadlines that have not been reached yet. This table is also the outbox of the
-- service: each row is an event waiting to be published once it is due, and is deleted
-- when Kafka has acknowledged the event.
CREATE TABLE deadlines (
    order_id       uuid        NOT NULL,
    event_type     text        NOT NULL CHECK (event_type IN ('PickingDue', 'PickupWindowClosed')),
    due_at         timestamptz NOT NULL,
    slot_start     timestamptz NOT NULL,
    slot_end       timestamptz NOT NULL,
    -- The version of the order from which the deadline follows. A deadline is never
    -- replaced by that of an older version.
    order_version  bigint      NOT NULL CHECK (order_version > 0),
    -- Determined when the deadline is set, not when the event is published. The event
    -- thus has the same ID, however often it is published.
    event_id       uuid        NOT NULL UNIQUE,
    correlation_id text        NOT NULL,
    causation_id   text        NOT NULL,
    traceparent    text        NOT NULL,
    PRIMARY KEY (order_id, event_type)
);

-- Finds the deadlines that are due, however many there are.
CREATE INDEX deadlines_due_at ON deadlines (due_at);
