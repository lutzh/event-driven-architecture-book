// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

//go:build integration

// Package servicetest contains the boilerplate of the integration tests: it starts a
// service along with the infrastructure that it needs, sends requests to it, and reads
// the events that it emits. What the events must contain is for the tests to say.
package servicetest

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/outbox"
)

// UnavailableKafka is an address where no broker listens.
const UnavailableKafka = "127.0.0.1:1"

// StartService runs the service in this process, waits until it accepts
// connections, and returns its base URL. When the test ends, it stops the
// service and checks that it shut down cleanly.
func StartService(t *testing.T, run func(context.Context) error, databaseURL, brokers string) string {
	t.Helper()
	address := freeAddress(t)
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("KAFKA_BROKERS", brokers)
	t.Setenv("HTTP_ADDRESS", address)

	// t.Context() is canceled before cleanup functions run. A separate context
	// keeps the service up until the cleanup below stops it.
	ctx, stop := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	var runErr error
	go func() {
		defer close(stopped)
		runErr = run(ctx)
	}()
	t.Cleanup(func() {
		stop()
		<-stopped
		if runErr != nil {
			t.Errorf("service stopped with error: %v", runErr)
		}
	})

	deadline := time.After(10 * time.Second)
	for {
		connection, err := net.DialTimeout("tcp", address, time.Second)
		if err == nil {
			connection.Close()
			return "http://" + address
		}
		select {
		case <-stopped:
			t.Fatal("service stopped before accepting connections")
		case <-deadline:
			t.Fatalf("service did not accept connections: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// freeAddress returns a local address with a currently unused port.
//
// NB: the port is released before the service binds it, so another process might
// take it in the interim. The service would then fail to start, and the test with
// it.
func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("finding a free port: %v", err)
	}
	defer listener.Close()
	return listener.Addr().String()
}

// StartPostgres starts PostgreSQL in a container, creates the service's database from
// the schema.sql in the folder of the test, and returns the connection string of that
// database.
func StartPostgres(t *testing.T, database string) string {
	t.Helper()
	// The image runs init scripts with psql, as the superuser named here, so
	// schema.sql can create the database and use \connect.
	container, err := postgres.Run(t.Context(), "postgres:17-alpine",
		postgres.WithUsername("app"),
		postgres.WithPassword("app"),
		postgres.WithInitScripts("schema.sql"),
		postgres.BasicWaitStrategies(),
	)
	// Registered before the error check, because a container that failed to
	// become ready still has to be removed.
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatalf("starting postgres: %v", err)
	}
	endpoint, err := container.PortEndpoint(t.Context(), "5432/tcp", "")
	if err != nil {
		t.Fatalf("getting postgres endpoint: %v", err)
	}
	return "postgres://app:app@" + endpoint + "/" + database + "?sslmode=disable"
}

// StartKafka starts Kafka in a container, creates the topics, and returns the broker's
// address.
func StartKafka(t *testing.T, topics ...outbox.Topic) string {
	t.Helper()
	container, err := kafka.Run(t.Context(), "confluentinc/confluent-local:7.5.0")
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatalf("starting kafka: %v", err)
	}
	brokers, err := container.Brokers(t.Context())
	if err != nil {
		t.Fatalf("getting kafka address: %v", err)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("creating Kafka client: %v", err)
	}
	defer client.Close()
	// Several partitions, so that a wrong record key would show as wrong order.
	for _, topic := range topics {
		if _, err := kadm.NewClient(client).CreateTopic(t.Context(), 3, 1, nil, string(topic)); err != nil {
			t.Fatalf("creating topic %s: %v", topic, err)
		}
	}
	return strings.Join(brokers, ",")
}
