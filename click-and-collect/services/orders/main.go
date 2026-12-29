// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

// The orders service takes the orders of customers, who collect them in a pickup slot of
// their choice.
//
// It publishes an event about every change to the "orders" topic. This file starts
// the service. The events are defined in events.go, and the HTTP handlers in api.go
// show how they come about. Orders, pickup slots and products, along with their
// representation in the database, are in order.go, slot.go and product.go.
package main

import (
	"context"

	"golang.org/x/sync/errgroup"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/api"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/config"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/database"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/outbox"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/service"
)

const name = "orders"

func main() { service.Run(name, run) }

func run(ctx context.Context) error {
	db, err := database.Open(ctx, config.DatabaseURL(name))
	if err != nil {
		return err
	}
	// Runs after g.Wait returns, when the HTTP server and the relay have stopped,
	// so work still in flight at shutdown can use the database.
	defer db.Close()

	slots, err := readSlotRules()
	if err != nil {
		return err
	}
	s := &server{db: db, slots: slots}
	handler := s.registerHandlers()

	g, ctx := errgroup.WithContext(ctx)
	// Publishes the events that the handlers store in the outbox. Events stored
	// after the relay has stopped stay in the database until the next start.
	g.Go(func() error { return outbox.RunRelay(ctx, db, config.KafkaBrokers()) })
	g.Go(func() error { return api.Serve(ctx, config.String("HTTP_ADDRESS", ":8081"), handler) })
	return g.Wait()
}
