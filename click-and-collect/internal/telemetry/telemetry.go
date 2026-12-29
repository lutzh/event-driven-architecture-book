// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

// Package telemetry sends the metrics and the logs of a service to an OpenTelemetry
// collector, which makes them available in Grafana.
//
// Telemetry merely observes the service. If the collector is unavailable, the data is
// lost, and the service carries on regardless.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/config"
)

const (
	// metricInterval is how often the metrics are sent. It is shorter than the default
	// of a minute, so that the effect of a request is soon visible.
	metricInterval = 10 * time.Second
	// stopTimeout bounds how long the last data can delay the end of the process.
	stopTimeout = 5 * time.Second
)

// Start begins to send metrics and logs under the name of the service. The logs are
// still written to the standard error output as well. If telemetry is disabled, that is
// all that happens to them, and nothing is sent.
//
// The caller must call the function returned before the process ends. It sends what has
// been collected since the last time.
func Start(ctx context.Context, service string) (stop func(), err error) {
	console := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if config.TelemetryDisabled() {
		slog.SetDefault(console)
		return func() {}, nil
	}
	// NB: these errors must not be sent to the collector. Each failure to reach it would
	// give rise to another log entry to send.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		console.Warn("sending telemetry", "error", err)
	}))

	source, err := describe(service)
	if err != nil {
		return nil, fmt.Errorf("describing service: %w", err)
	}
	metrics, err := startMetrics(ctx, source)
	if err != nil {
		return nil, fmt.Errorf("starting metrics: %w", err)
	}
	logs, err := startLogs(ctx, source, console.Handler())
	if err != nil {
		return nil, fmt.Errorf("starting logs: %w", err)
	}

	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
		defer cancel()
		if err := errors.Join(metrics.Shutdown(ctx), logs.Shutdown(ctx)); err != nil {
			console.Warn("sending the last telemetry", "error", err)
		}
	}, nil
}

// describe returns the attributes that all data of this process has in common. The ID
// distinguishes the instances of the service, whose metrics would otherwise overwrite
// one another.
func describe(service string) (*resource.Resource, error) {
	return resource.Merge(resource.Default(), resource.NewSchemaless(
		semconv.ServiceName(service),
		semconv.ServiceInstanceID(uuid.NewString()),
	))
}

// startMetrics makes the metrics that any package records be sent at regular intervals.
func startMetrics(ctx context.Context, source *resource.Resource) (*sdkmetric.MeterProvider, error) {
	exporter, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(config.CollectorURL()+"/v1/metrics"))
	if err != nil {
		return nil, err
	}
	provider := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(source),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exporter, sdkmetric.WithInterval(metricInterval))),
	)
	otel.SetMeterProvider(provider)
	return provider, nil
}

// startLogs makes everything logged with slog be sent, and written to console.
func startLogs(ctx context.Context, source *resource.Resource, console slog.Handler) (*sdklog.LoggerProvider, error) {
	exporter, err := otlploghttp.New(ctx, otlploghttp.WithEndpointURL(config.CollectorURL()+"/v1/logs"))
	if err != nil {
		return nil, err
	}
	provider := sdklog.NewLoggerProvider(
		sdklog.WithResource(source),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(exporter)),
	)
	collector := basicTypes{otelslog.NewHandler("slog", otelslog.WithLoggerProvider(provider))}
	slog.SetDefault(slog.New(slog.NewMultiHandler(console, collector)))
	return provider, nil
}
