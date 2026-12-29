// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"
)

// readinessTimeout bounds the check in Ready. It is shorter than the default
// timeout of a Kubernetes probe (1s), so that a dependency that hangs yields a 503
// and a log entry instead of a probe that times out without explanation.
const readinessTimeout = 500 * time.Millisecond

// Live handles the Kubernetes liveness probe: can this process still answer
// requests? If the probe keeps failing, Kubernetes restarts the container.
//
// It deliberately does not check any dependencies. Restarting the service cannot
// remedy the outage of a database; it would merely add restarting services to it.
func Live(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
}

// Ready returns a handler for the Kubernetes readiness probe: can this instance do
// useful work right now? It is ready if check returns nil.
//
// While the probe fails, Kubernetes sends the instance no traffic through the
// Service, but keeps it running, so it takes requests again as soon as check
// succeeds. Hence check should cover only what requests cannot do without.
func Ready(check func(ctx context.Context) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
		defer cancel()
		if err := check(ctx); err != nil {
			slog.WarnContext(r.Context(), "not ready", "error", err)
			Error(w, http.StatusServiceUnavailable, "service is not ready")
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}
