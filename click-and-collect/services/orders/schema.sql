-- This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
-- may be lacking in other aspects that are not relevant to that goal.
--
-- Copyright (c) 2026 Lutz Huehnken
-- SPDX-License-Identifier: MIT

-- Creates the orders service's database and tables. Run it once with psql,
-- connected to any existing database (\connect is a psql command):
--
--   psql postgres://user:password@localhost:5432/postgres -f services/orders/schema.sql

CREATE DATABASE orders;
\connect orders

CREATE TABLE products (
    product_id       uuid PRIMARY KEY,
    name             text    NOT NULL,
    -- The price of a piece, or of a kilogram for weighed goods.
    unit_price_cents bigint  NOT NULL CHECK (unit_price_cents > 0),
    weighed          boolean NOT NULL
);

-- The range of products is fixed. No service maintains it.
INSERT INTO products (product_id, name, unit_price_cents, weighed) VALUES
    ('00000000-0000-0000-0000-000000000001', 'Whole milk, 1 l',    129, false),
    ('00000000-0000-0000-0000-000000000002', 'Free-range eggs, 6', 249, false),
    ('00000000-0000-0000-0000-000000000003', 'Sourdough loaf',     380, false),
    ('00000000-0000-0000-0000-000000000004', 'Apples',             299, true),
    ('00000000-0000-0000-0000-000000000005', 'Carrots',            149, true),
    ('00000000-0000-0000-0000-000000000006', 'Mature Cheddar',    1890, true);

CREATE TABLE orders (
    order_id    uuid PRIMARY KEY,
    -- Customers belong to the customers service, so there is no foreign key.
    customer_id uuid        NOT NULL,
    status      text        NOT NULL CHECK (status IN ('placed', 'canceled')),
    slot_start  timestamptz NOT NULL,
    -- Starts at 1 and increases by 1 with every change. It is the sequence
    -- number of the event about that change, so every change of the version must
    -- emit exactly one event. Otherwise consumers would see a gap.
    version     bigint      NOT NULL CHECK (version > 0)
);

-- The lines never change after the order has been placed. They contain a copy of the
-- product, because a later change of the price must not affect the order.
CREATE TABLE order_lines (
    order_id         uuid    NOT NULL REFERENCES orders,
    -- The position in the order, starting at 1.
    line_no          int     NOT NULL,
    product_id       uuid    NOT NULL,
    product_name     text    NOT NULL,
    unit_price_cents bigint  NOT NULL,
    weighed          boolean NOT NULL,
    -- Pieces, or grams for weighed goods.
    quantity         int     NOT NULL CHECK (quantity > 0),
    PRIMARY KEY (order_id, line_no)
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
