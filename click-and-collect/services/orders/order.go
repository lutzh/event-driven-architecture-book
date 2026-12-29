// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// OrderID identifies an order. It is assigned by this service.
type OrderID string

// CustomerID identifies a customer. It is assigned by the customers service.
type CustomerID string

// Version counts the changes of an order, starting at 1 for its placement.
//
// INVARIANT: every new version is stored in the same transaction as exactly one
// event, which has the version as its sequence number. Consumers can rely on
// sequence numbers without gaps.
//
// It also serves for optimistic locking: a change is stored only if the order still
// has the version on which the change is based. Clients receive the version in the
// ETag header, and return it in the If-Match header of a change.
type Version int64

// orderStatus says how far an order has progressed.
type orderStatus string

const (
	statusPlaced   orderStatus = "placed"
	statusCanceled orderStatus = "canceled"
)

// Quantity is a number of pieces, or of grams for weighed goods.
type Quantity int32

type order struct {
	OrderID    OrderID
	CustomerID CustomerID
	Status     orderStatus
	Slot       pickupSlot
	// Lines never change once the order has been placed.
	Lines   []orderLine
	Version Version
}

type orderLine struct {
	// Product is a copy from the time at which the order was placed. A later change of
	// the price does not affect the order.
	Product  product
	Quantity Quantity
}

// newOrder returns the first version of a new order.
func newOrder(customerID CustomerID, slot pickupSlot, lines []orderLine) order {
	return order{
		OrderID:    OrderID(uuid.Must(uuid.NewV7()).String()),
		CustomerID: customerID,
		Status:     statusPlaced,
		Slot:       slot,
		Lines:      lines,
		Version:    1,
	}
}

// reschedule returns the next version of the order, with a different slot. If the
// order already has that slot, it returns o.
func (o order) reschedule(slot pickupSlot) (order, error) {
	if o.Status == statusCanceled {
		return order{}, errOrderCanceled
	}
	if slot.start.Equal(o.Slot.start) {
		return o, nil
	}
	rescheduled := o
	rescheduled.Slot = slot
	rescheduled.Version = o.Version + 1
	return rescheduled, nil
}

// cancel returns the next version of the order, which is canceled. If it already is,
// it returns o.
func (o order) cancel() order {
	if o.Status == statusCanceled {
		return o
	}
	canceled := o
	canceled.Status = statusCanceled
	canceled.Version = o.Version + 1
	return canceled
}

// estimatedTotal is the expected price of the order. It is an estimate, because the
// exact weight of weighed goods is known only when the order is picked.
func (o order) estimatedTotal() MoneyCents {
	var total MoneyCents
	for _, line := range o.Lines {
		total += line.estimatedPrice()
	}
	return total
}

// gramsPerKilogram converts between the quantity of weighed goods, which is in grams,
// and their price, which is per kilogram.
const gramsPerKilogram = 1000

// estimatedPrice is rounded to the nearest cent.
func (l orderLine) estimatedPrice() MoneyCents {
	price := MoneyCents(l.Quantity) * l.Product.UnitPrice
	if l.Product.Weighed {
		return (price + gramsPerKilogram/2) / gramsPerKilogram
	}
	return price
}

// findOrder reads an order. It returns pgx.ErrNoRows if there is none with id.
//
// The two queries need no common transaction. Only the first reads what can change,
// as the lines stay the same once the order has been placed.
func (s *server) findOrder(ctx context.Context, id OrderID) (order, error) {
	o := order{OrderID: id}
	var slotStart time.Time
	err := s.db.QueryRow(ctx,
		`SELECT customer_id, status, slot_start, version FROM orders WHERE order_id = $1`, id).
		Scan(&o.CustomerID, &o.Status, &slotStart, &o.Version)
	if err != nil {
		return order{}, fmt.Errorf("reading order: %w", err)
	}
	o.Slot = s.slots.newSlot(slotStart)
	o.Lines, err = s.findOrderLines(ctx, id)
	if err != nil {
		return order{}, err
	}
	return o, nil
}

// findOrderLines reads the lines of an order, in the sequence in which the customer
// has stated them.
func (s *server) findOrderLines(ctx context.Context, id OrderID) ([]orderLine, error) {
	rows, err := s.db.Query(ctx,
		`SELECT product_id, product_name, unit_price_cents, weighed, quantity
		 FROM order_lines WHERE order_id = $1 ORDER BY line_no`, id)
	if err != nil {
		return nil, fmt.Errorf("querying order lines: %w", err)
	}
	lines, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (orderLine, error) {
		var l orderLine
		err := row.Scan(&l.Product.ProductID, &l.Product.Name, &l.Product.UnitPrice, &l.Product.Weighed, &l.Quantity)
		return l, err
	})
	if err != nil {
		return nil, fmt.Errorf("reading order lines: %w", err)
	}
	return lines, nil
}

// insertOrder saves a new order along with its lines.
func insertOrder(ctx context.Context, tx pgx.Tx, placed order) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO orders (order_id, customer_id, status, slot_start, version) VALUES ($1, $2, $3, $4, $5)`,
		placed.OrderID, placed.CustomerID, placed.Status, placed.Slot.start, placed.Version)
	if err != nil {
		return fmt.Errorf("inserting order: %w", err)
	}
	for i, line := range placed.Lines {
		_, err := tx.Exec(ctx,
			`INSERT INTO order_lines (order_id, line_no, product_id, product_name, unit_price_cents, weighed, quantity)
			 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			placed.OrderID, i+1, line.Product.ProductID, line.Product.Name, line.Product.UnitPrice, line.Product.Weighed, line.Quantity)
		if err != nil {
			return fmt.Errorf("inserting order line %d: %w", i+1, err)
		}
	}
	return nil
}

// updateOrder saves the changed order by means of optimistic locking: the update takes
// effect only if the stored order still has the previous version. Of several
// concurrent changes, only one can thus create the next version.
//
// NB: comparing the versions after reading the order does not suffice. Between that
// and this update, another request could still change the order.
//
// If no row is updated, the version must have changed: findExpectedOrder has already
// established that the order exists.
func updateOrder(ctx context.Context, tx pgx.Tx, changed order, previous Version) error {
	result, err := tx.Exec(ctx,
		`UPDATE orders SET status = $1, slot_start = $2, version = $3 WHERE order_id = $4 AND version = $5`,
		changed.Status, changed.Slot.start, changed.Version, changed.OrderID, previous)
	if err != nil {
		return fmt.Errorf("updating order: %w", err)
	}
	if result.RowsAffected() == 0 {
		return errConcurrentModification
	}
	return nil
}
