// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package kafka

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// lagTimeout bounds how long the measurement of the lag can hold up the sending of all
// metrics while Kafka is unavailable.
const lagTimeout = 2 * time.Second

// metrics measures, per topic, how many events a Kafka client consumes, and the
// lag of its consumer group. A lag that keeps growing shows that the group cannot keep
// up, or cannot process an event at all.
//
// It is a hook, which the client calls when it is created, delivers a record, and is
// closed.
type metrics struct {
	group        string
	consumed     metric.Int64Counter
	lag          metric.Int64ObservableGauge
	registration metric.Registration
}

// newMetrics returns the hook for a client that belongs to group.
func newMetrics(group string) (*metrics, error) {
	meter := otel.Meter("consumer")
	consumed, consumedErr := meter.Int64Counter("consumer.events.consumed",
		metric.WithDescription("Number of events consumed from Kafka"))
	// NB: every instance of the service reports the lag of the whole group. To add up
	// their values would count the events several times.
	lag, lagErr := meter.Int64ObservableGauge("consumer.lag",
		metric.WithDescription("Number of events in Kafka that the consumer group has not processed yet"))
	if err := errors.Join(consumedErr, lagErr); err != nil {
		return nil, err
	}
	return &metrics{group: group, consumed: consumed, lag: lag}, nil
}

// OnNewClient begins to measure the lag.
func (m *metrics) OnNewClient(client *kgo.Client) {
	admin := kadm.NewClient(client)
	registration, err := otel.Meter("consumer").RegisterCallback(
		func(ctx context.Context, observer metric.Observer) error {
			m.measureLag(ctx, admin, observer)
			return nil
		}, m.lag)
	if err != nil {
		slog.Warn("registering consumer metrics", "error", err)
		return
	}
	m.registration = registration
}

// OnFetchRecordUnbuffered counts a record that the service receives. Those that the
// client discards, for example because another instance takes over the partition, do
// not count.
func (m *metrics) OnFetchRecordUnbuffered(record *kgo.Record, polled bool) {
	if polled {
		m.consumed.Add(context.Background(), 1, metric.WithAttributes(attribute.String("topic", record.Topic)))
	}
}

// OnClientClosed ends the measurement of the lag, which needs the client.
func (m *metrics) OnClientClosed(*kgo.Client) {
	if m.registration == nil {
		return
	}
	if err := m.registration.Unregister(); err != nil {
		slog.Warn("unregistering consumer metrics", "error", err)
	}
}

// measureLag is called whenever the metrics are about to be sent.
//
// NB: it only logs an error. If it were returned to OpenTelemetry, no metrics would be
// sent at all while Kafka is unavailable, not even those that have nothing to do with it.
func (m *metrics) measureLag(ctx context.Context, admin *kadm.Client, observer metric.Observer) {
	ctx, cancel := context.WithTimeout(ctx, lagTimeout)
	defer cancel()
	groups, err := admin.Lag(ctx, m.group)
	if err := errors.Join(err, groups.Error()); err != nil {
		slog.Warn("measuring consumer lag", "error", err)
		return
	}
	for topic, lag := range groups[m.group].Lag.TotalByTopic() {
		observer.ObserveInt64(m.lag, lag.Lag, metric.WithAttributes(attribute.String("topic", topic)))
	}
}
