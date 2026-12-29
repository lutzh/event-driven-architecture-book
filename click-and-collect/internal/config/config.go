// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

// Package config reads service configuration from environment variables.
package config

import (
	"fmt"
	"os"
	"strings"
	"time"
)

// String returns the value of the environment variable key, or fallback if it
// is unset or empty.
func String(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

// Duration returns the value of the environment variable key, for example "90s" or
// "2h", or fallback if it is unset or empty.
func Duration(key string, fallback time.Duration) (time.Duration, error) {
	value := os.Getenv(key)
	if value == "" {
		return fallback, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("reading %s: %w", key, err)
	}
	return duration, nil
}

// DatabaseURL is the connection string of the service's own database.
// Each service has its own database, named after the service.
func DatabaseURL(database string) string {
	return String("DATABASE_URL", "postgres://app:app@localhost:5432/"+database)
}

// KafkaBrokers returns the addresses of the Kafka brokers to connect to first,
// from a comma-separated list.
func KafkaBrokers() []string {
	return strings.Split(String("KAFKA_BROKERS", "localhost:9092"), ",")
}

// CollectorURL is the address of the OpenTelemetry collector, without the path. The
// variable is the one that the OpenTelemetry specification defines.
func CollectorURL() string {
	return strings.TrimSuffix(String("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318"), "/")
}

// TelemetryDisabled reports whether metrics and logs are not to be sent at all, for
// example because no collector is running. The OpenTelemetry specification defines the
// variable, and that only "true", in upper or lower case, disables telemetry.
func TelemetryDisabled() bool {
	return strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true")
}
