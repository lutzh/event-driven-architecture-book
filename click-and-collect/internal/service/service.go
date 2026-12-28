// Package service runs a service as a well-behaved process, which shuts down in an
// orderly fashion when it is asked to stop.
package service

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

// Run calls run and exits the process with status 1 if it returns an error.
//
// SIGTERM, with which Kubernetes stops a container, and SIGINT (Ctrl-C) cancel the
// context passed to run. It must then finish its work in progress, release its
// resources and return nil. Kubernetes kills the process if that takes longer than
// the pod's termination grace period, which is 30 seconds by default.
//
// NB: Kubernetes removes a pod from its Services and sends SIGTERM at the same
// time, so new requests may still arrive for a moment. A preStop hook that sleeps
// for a few seconds, configured in the pod, ensures that they are served.
func Run(run func(ctx context.Context) error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// Restores the default behaviour once the shutdown begins, so that a second
	// signal ends the process at once should the shutdown take too long.
	context.AfterFunc(ctx, stop)

	// os.Exit skips deferred functions. It is called only after run has returned,
	// and thus after run's own deferred functions have released its resources.
	if err := run(ctx); err != nil {
		slog.Error("stopped", "error", err)
		os.Exit(1)
	}
}
