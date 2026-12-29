// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHealthProbes(t *testing.T) {
	tests := []struct {
		name    string
		handler http.HandlerFunc
		want    int
	}{
		{name: "running service is live", handler: Live, want: http.StatusOK},
		{name: "service is ready if the check succeeds",
			handler: Ready(func(ctx context.Context) error { return nil }), want: http.StatusOK},
		{name: "service is not ready if the check fails",
			handler: Ready(func(ctx context.Context) error { return errors.New("unavailable") }), want: http.StatusServiceUnavailable},
		{name: "service is not ready if the check hangs",
			handler: Ready(func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }), want: http.StatusServiceUnavailable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			test.handler(recorder, httptest.NewRequest(http.MethodGet, "/", nil))
			if recorder.Code != test.want {
				t.Errorf("status = %d, want %d", recorder.Code, test.want)
			}
		})
	}
}
