// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

// Package kafka creates the Kafka clients with which the services consume events. What a
// service does with the events, and when it commits their offsets, is not hidden here, but
// visible in its consumer loop.
package kafka

import (
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/outbox"
)

// NewConsumer returns a client that reads the events on the topics, and measures how many
// it reads and the consumer lag. The caller must close it.
//
// The group is the name of the service. If several instances of it run, Kafka divides
// the partitions among them, as they belong to the same consumer group. A new group
// starts with the oldest event in Kafka.
//
// NB: the client does not commit any offsets itself. The caller must do so, and only once
// the events have been processed. Otherwise, a crash could lose events.
func NewConsumer(brokers []string, group string, topics ...outbox.Topic) (*kgo.Client, error) {
	metrics, err := newMetrics(group)
	if err != nil {
		return nil, fmt.Errorf("creating consumer metrics: %w", err)
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topicNames(topics)...),
		kgo.DisableAutoCommit(),
		kgo.WithHooks(metrics),
	)
	if err != nil {
		return nil, fmt.Errorf("creating Kafka consumer: %w", err)
	}
	return client, nil
}

func topicNames(topics []outbox.Topic) []string {
	names := make([]string, len(topics))
	for i, topic := range topics {
		names[i] = string(topic)
	}
	return names
}
