// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

// Package service runs a service as a well-behaved process, which shuts down in an
// orderly fashion when it is asked to stop, and sends telemetry while it runs.
package service

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/telemetry"
)

// Run calls run and exits the process with status 1 if it returns an error. The metrics
// and the logs are sent under the given name of the service.
//
// SIGTERM, with which Kubernetes stops a container, and SIGINT (Ctrl-C) cancel the
// context passed to run. It must then finish its work in progress, release its
// resources and return nil. Kubernetes kills the process if that takes longer than
// the pod's termination grace period, which is 30 seconds by default.
//
// NB: Kubernetes removes a pod from its Services and sends SIGTERM at the same
// time, so new requests may still arrive for a moment. A preStop hook that sleeps
// for a few seconds, configured in the pod, ensures that they are served.
func Run(name string, run func(ctx context.Context) error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// Restores the default behavior once the shutdown begins, so that a second
	// signal ends the process at once should the shutdown take too long.
	context.AfterFunc(ctx, stop)

	stopTelemetry, err := telemetry.Start(ctx, name)
	if err != nil {
		slog.Error("starting telemetry", "error", err)
		os.Exit(1)
	}
	err = run(ctx)
	if err != nil {
		slog.Error("stopped", "error", err)
	}
	// Comes last, so that everything logged during the shutdown is sent as well.
	stopTelemetry()

	// os.Exit skips deferred functions. It is called only after run has returned,
	// and thus after run's own deferred functions have released its resources.
	if err != nil {
		os.Exit(1)
	}
}
