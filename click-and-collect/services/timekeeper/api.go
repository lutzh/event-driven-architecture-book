// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"net/http"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/api"
)

// registerHandlers returns a handler for the health checks. The service has no other
// HTTP API, as it communicates only through events.
func (t *timekeeper) registerHandlers() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", api.Live)
	// Kafka is not checked. While it is down, the service can do nothing but wait, and the
	// deadlines stay in the database.
	mux.HandleFunc("GET /readyz", api.Ready(t.db.Ping))
	return mux
}
