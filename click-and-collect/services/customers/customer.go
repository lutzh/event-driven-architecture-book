// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"fmt"
	"net/mail"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// CustomerID identifies a customer. It is assigned by this service.
type CustomerID string

// Version counts the changes of a customer, starting at 1 for the registration.
//
// INVARIANT: every new version is stored in the same transaction as exactly one
// event, which has the version as its sequence number. Consumers can rely on
// sequence numbers without gaps.
//
// It also serves for optimistic locking: a change is stored only if the customer
// still has the version on which the change is based. Clients receive the version
// in the ETag header, and return it in the If-Match header of a change.
type Version int64

type customer struct {
	CustomerID CustomerID `json:"customer_id"`
	Name       string     `json:"name"`
	Email      string     `json:"email"`
	Version    Version    `json:"-"`
}

// The maximum lengths in characters. They also ensure that no event becomes too large
// for Kafka, which would block the relay.
const (
	maxNameLength = 200
	// maxEmailLength is the maximum length of an address that email can deliver to.
	maxEmailLength = 254
)

// validate checks the attributes that clients can set.
func (c customer) validate() error {
	if strings.TrimSpace(c.Name) == "" {
		return fmt.Errorf("%w: name is required", errBadRequest)
	}
	// Among the control characters is NUL, which PostgreSQL cannot store in a text.
	if strings.ContainsFunc(c.Name, unicode.IsControl) {
		return fmt.Errorf("%w: name contains control characters", errBadRequest)
	}
	if utf8.RuneCountInString(c.Name) > maxNameLength {
		return fmt.Errorf("%w: name is longer than %d characters", errBadRequest, maxNameLength)
	}
	// ParseAddress also accepts an address with a display name, such as
	// "Ada <ada@example.com>". The same address could then be registered twice.
	address, err := mail.ParseAddress(c.Email)
	if err != nil || address.Address != c.Email {
		return fmt.Errorf("%w: invalid email", errBadRequest)
	}
	if utf8.RuneCountInString(c.Email) > maxEmailLength {
		return fmt.Errorf("%w: email is longer than %d characters", errBadRequest, maxEmailLength)
	}
	return nil
}

// findCustomer reads a customer. It returns pgx.ErrNoRows if there is none with id.
func (s *server) findCustomer(ctx context.Context, id CustomerID) (customer, error) {
	c := customer{CustomerID: id}
	err := s.db.QueryRow(ctx,
		`SELECT name, email, version FROM customers WHERE customer_id = $1`, id).
		Scan(&c.Name, &c.Email, &c.Version)
	if err != nil {
		return customer{}, fmt.Errorf("reading customer: %w", err)
	}
	return c, nil
}

// insertCustomer saves a new customer.
//
// The unique constraint on email guarantees that an address is registered only once,
// even when requests arrive concurrently.
func insertCustomer(ctx context.Context, tx pgx.Tx, registered customer) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO customers (customer_id, name, email, version) VALUES ($1, $2, $3, $4)`,
		registered.CustomerID, registered.Name, registered.Email, registered.Version)
	if err != nil {
		return fmt.Errorf("inserting customer: %w", err)
	}
	return nil
}

// updateCustomer saves the changed customer by means of optimistic locking: the
// update takes effect only if the stored customer still has the previous version. Of
// several concurrent changes, only one can thus create the next version.
//
// NB: comparing the versions after reading the customer does not suffice. Between
// that and this update, another request could still change the customer.
//
// If no row is updated, the version must have changed: applyChange has already
// established that the customer exists.
func updateCustomer(ctx context.Context, tx pgx.Tx, changed customer, previous Version) error {
	result, err := tx.Exec(ctx,
		`UPDATE customers SET name = $1, email = $2, version = $3 WHERE customer_id = $4 AND version = $5`,
		changed.Name, changed.Email, changed.Version, changed.CustomerID, previous)
	if err != nil {
		return fmt.Errorf("updating customer: %w", err)
	}
	if result.RowsAffected() == 0 {
		return errConcurrentModification
	}
	return nil
}
