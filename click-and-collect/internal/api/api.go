// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

// Package api provides HTTP server helpers shared by the services.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const (
	readHeaderTimeout = 5 * time.Second
	shutdownTimeout   = 10 * time.Second
)

// Serve serves handler on address until ctx is canceled, then shuts down
// gracefully. It returns nil after a clean shutdown.
//
// It also measures the number and the duration of the requests, per route and status.
func Serve(ctx context.Context, address string, handler http.Handler) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: otelhttp.NewHandler(handler, "http"), ReadHeaderTimeout: readHeaderTimeout}

	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	slog.Info("listening", "address", listener.Addr().String())

	select {
	case err := <-serveErr:
		return err
	case <-ctx.Done():
	}

	// ctx is already canceled, so the shutdown needs a deadline of its own.
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return errors.Join(err, server.Close())
	}
	return nil
}

// Decode reads the JSON request body into a T. It does not write a response:
// the handler decides how to report the error, usually as a 400.
//
// Unknown fields are deliberately ignored, so that clients may begin to send new
// attributes without breaking services that do not yet know them.
func Decode[T any](request *http.Request) (T, error) {
	var value T
	if err := json.NewDecoder(request.Body).Decode(&value); err != nil {
		// On failure, value may be partially filled, so return a zero T instead.
		var zero T
		return zero, fmt.Errorf("invalid request body: %w", err)
	}
	return value, nil
}

// Error writes an error response: {"error": "..."}.
func Error(w http.ResponseWriter, status int, message string) {
	JSON(w, status, map[string]string{"error": message})
}

// InternalError logs err and writes a 500 response. The response leaves out the
// details, which could reveal internals such as SQL or host names.
func InternalError(w http.ResponseWriter, r *http.Request, err error) {
	slog.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	Error(w, http.StatusInternalServerError, "internal server error")
}

// JSON writes v as the JSON response body.
func JSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	// The status line has already been sent, so the client can no longer be told of
	// a failure. Logging it is all that remains.
	if err := enc.Encode(v); err != nil {
		slog.Error("writing JSON response", "error", err)
	}
}
