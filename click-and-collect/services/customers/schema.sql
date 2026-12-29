-- This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
-- may be lacking in other aspects that are not relevant to that goal.
--
-- Copyright (c) 2026 Lutz Huehnken
-- SPDX-License-Identifier: MIT

-- Creates the customers service's database and tables. Run it once with psql,
-- connected to any existing database (\connect is a psql command):
--
--   psql postgres://user:password@localhost:5432/postgres -f services/customers/schema.sql

CREATE DATABASE customers;
\connect customers

CREATE TABLE customers (
    customer_id uuid PRIMARY KEY,
    name        text NOT NULL,
    email       text NOT NULL UNIQUE,
    -- Starts at 1 and increases by 1 with every change. It is the sequence
    -- number of the event about that change, so every change of the version must
    -- emit exactly one event. Otherwise consumers would see a gap.
    version     bigint NOT NULL CHECK (version > 0)
);

-- Events waiting to be published to Kafka. They are inserted in the transaction
-- that changes the data, and deleted when Kafka has acknowledged them.
CREATE TABLE outbox (
    -- The order in which events are published.
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic          text  NOT NULL,
    key            text  NOT NULL,
    event_type     text  NOT NULL,
    schema_name    text  NOT NULL,
    schema_version text  NOT NULL,
    -- The relay publishes the event only after the request has been answered, so the
    -- position in the trace has to be stored along with the event.
    traceparent    text  NOT NULL,
    value          bytea NOT NULL
);
