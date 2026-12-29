// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package telemetry

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"go.opentelemetry.io/otel"
)

func TestStopSendsMetricsAndLogs(t *testing.T) {
	var mu sync.Mutex
	received := map[string][]byte{}
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("reading request: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		received[r.URL.Path] = append(received[r.URL.Path], body...)
	}))
	defer collector.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
	t.Setenv("OTEL_SDK_DISABLED", "false")
	previous := slog.Default()
	defer slog.SetDefault(previous)

	stop, err := Start(t.Context(), "test-service")
	if err != nil {
		t.Fatalf("starting telemetry: %v", err)
	}
	counter, err := otel.Meter("test").Int64Counter("test.counter")
	if err != nil {
		t.Fatalf("creating counter: %v", err)
	}
	counter.Add(t.Context(), 1)
	slog.Info("test message", "test_key", "test value")
	stop()

	mu.Lock()
	defer mu.Unlock()
	// Protobuf contains strings as they are, so there is no need to decode the bodies.
	tests := []struct {
		path string
		want []string
	}{
		{path: "/v1/metrics", want: []string{"test-service", "test.counter"}},
		{path: "/v1/logs", want: []string{"test-service", "test message", "test_key", "test value"}},
	}
	for _, test := range tests {
		for _, want := range test.want {
			if !bytes.Contains(received[test.path], []byte(want)) {
				t.Errorf("%s has not received %q", test.path, want)
			}
		}
	}
}

func TestDisabledTelemetrySendsNothing(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		wantSent bool
	}{
		{name: "true disables telemetry", value: "true", wantSent: false},
		{name: "upper case is accepted", value: "TRUE", wantSent: false},
		{name: "false leaves telemetry enabled", value: "false", wantSent: true},
		{name: "empty leaves telemetry enabled", value: "", wantSent: true},
		{name: "any other value leaves telemetry enabled", value: "1", wantSent: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var requests atomic.Int64
			collector := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				requests.Add(1)
			}))
			defer collector.Close()
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
			t.Setenv("OTEL_SDK_DISABLED", test.value)
			previous := slog.Default()
			defer slog.SetDefault(previous)

			stop, err := Start(t.Context(), "test-service")
			if err != nil {
				t.Fatalf("starting telemetry: %v", err)
			}
			slog.Info("test message")
			// Sends whatever is still waiting, so nothing can arrive after it.
			stop()

			if sent := requests.Load() > 0; sent != test.wantSent {
				t.Errorf("telemetry sent = %t, want %t", sent, test.wantSent)
			}
		})
	}
}
