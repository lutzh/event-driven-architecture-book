// Package config reads service configuration from environment variables.
package config

import (
	"os"
	"strings"
)

// String returns the value of the environment variable key, or fallback if it
// is unset or empty.
func String(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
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
