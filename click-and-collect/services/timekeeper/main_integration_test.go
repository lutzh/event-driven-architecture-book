// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

//go:build integration

package main

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/database"
	commonv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/common/v1"
	ordersv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/orders/v1"
	timekeeperv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/timekeeper/v1"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/outbox"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/servicetest"
)

func TestDeadlinesReachedArePublished(t *testing.T) {
	brokers := servicetest.StartKafka(t, ordersTopic, timekeeperTopic)
	databaseURL := servicetest.StartPostgres(t, name)
	servicetest.StartService(t, run, databaseURL, brokers)
	now := time.Now().Truncate(time.Second)

	// Both deadlines have passed, so both events are due, in the correct order.
	over := newOrder(now.Add(-3 * time.Hour))
	overPlaced := over.publish(t, brokers, orderPlaced)
	// Picking is due in five seconds, and the slot is not over.
	soon := newOrder(now.Add(defaultRules.leadTime + 5*time.Second))
	soonPlaced := soon.publish(t, brokers, orderPlaced)
	// Nothing is due yet.
	later := newOrder(now.Add(24 * time.Hour))
	later.publish(t, brokers, orderPlaced)

	events := byOrder(t, servicetest.Consume(t, brokers, timekeeperTopic, 3))
	if received := time.Now(); received.Before(now.Add(5 * time.Second)) {
		t.Errorf("last event was published at %v, before the deadline at %v", received, now.Add(5*time.Second))
	}
	if len(events[over.orderID]) != 2 || len(events[soon.orderID]) != 1 {
		t.Fatalf("got %d and %d events, want 2 and 1", len(events[over.orderID]), len(events[soon.orderID]))
	}
	checkEvent(t, events[over.orderID][0], pickingDue, over, overPlaced)
	checkEvent(t, events[over.orderID][1], pickupWindowClosed, over, overPlaced)
	checkEvent(t, events[soon.orderID][0], pickingDue, soon, soonPlaced)

	waitForDeadlines(t, databaseURL, over.orderID)
	waitForDeadlines(t, databaseURL, soon.orderID, pickupWindowClosed)
	waitForDeadlines(t, databaseURL, later.orderID, pickingDue, pickupWindowClosed)
}

func TestChangesOfOrderReplaceDeadlines(t *testing.T) {
	brokers := servicetest.StartKafka(t, ordersTopic, timekeeperTopic)
	databaseURL := servicetest.StartPostgres(t, name)
	servicetest.StartService(t, run, databaseURL, brokers)
	now := time.Now().Truncate(time.Second)
	tomorrow, soon := now.Add(24*time.Hour), now.Add(30*time.Minute)

	// The order is rescheduled after picking has become due, first to a later slot, and
	// then to one for which picking is due again.
	first := newOrder(soon)
	placed := first.publish(t, brokers, orderPlaced)
	servicetest.Consume(t, brokers, timekeeperTopic, 1)
	second := first.reschedule(tomorrow)
	second.publish(t, brokers, orderRescheduled)
	third := second.reschedule(soon.Add(time.Minute))
	rescheduled := third.publish(t, brokers, orderRescheduled)

	events := servicetest.Consume(t, brokers, timekeeperTopic, 2)
	checkEvent(t, events[0], pickingDue, first, placed)
	checkEvent(t, events[1], pickingDue, third, rescheduled)
	waitForDeadlines(t, databaseURL, first.orderID, pickupWindowClosed)

	// The deadline that remains no longer applies once the order has been canceled.
	third.cancel().publish(t, brokers, orderCanceled)
	waitForDeadlines(t, databaseURL, first.orderID)
}

// Consumers can recognize a duplicate only if it has the same event ID.
func TestDuplicateEventCausesSameEventAgain(t *testing.T) {
	brokers := servicetest.StartKafka(t, ordersTopic, timekeeperTopic)
	servicetest.StartService(t, run, servicetest.StartPostgres(t, name), brokers)

	o := newOrder(time.Now().Truncate(time.Second).Add(30 * time.Minute))
	placed := o.publish(t, brokers, orderPlaced)
	first := servicetest.Consume(t, brokers, timekeeperTopic, 1)[0]
	checkEvent(t, first, pickingDue, o, placed)

	servicetest.Publish(t, brokers, ordersTopic, o.orderID, placed)
	second := servicetest.Consume(t, brokers, timekeeperTopic, 2)[1]
	if !reflect.DeepEqual(second, first) {
		t.Errorf("second event = %+v, want the same as the first: %+v", second, first)
	}
}

func TestEventIsRetriedUntilItSucceeds(t *testing.T) {
	brokers := servicetest.StartKafka(t, ordersTopic, timekeeperTopic)
	databaseURL := servicetest.StartPostgres(t, name)
	servicetest.StartService(t, run, databaseURL, brokers)

	// Without its table, the service cannot process any event.
	execute(t, databaseURL, `ALTER TABLE deadlines RENAME TO unavailable`)
	o := newOrder(time.Now().Truncate(time.Second).Add(30 * time.Minute))
	placed := o.publish(t, brokers, orderPlaced)
	time.Sleep(2 * time.Second)
	execute(t, databaseURL, `ALTER TABLE unavailable RENAME TO deadlines`)

	checkEvent(t, servicetest.Consume(t, brokers, timekeeperTopic, 1)[0], pickingDue, o, placed)
}

// An older event can be processed after a newer one if another instance of the service
// has taken over the partition in the meantime.
func TestOutdatedEventDoesNotReplaceDeadlines(t *testing.T) {
	databaseURL := servicetest.StartPostgres(t, name)
	tk := newTimekeeper(t, databaseURL)
	placed := newOrder(time.Now().Truncate(time.Second).Add(24 * time.Hour))
	rescheduled := placed.reschedule(placed.slotStart.Add(time.Hour))

	process(t, tk, placed.event(orderPlaced))
	process(t, tk, rescheduled.event(orderRescheduled))
	process(t, tk, placed.event(orderPlaced))

	var slotStart time.Time
	query := `SELECT DISTINCT slot_start FROM deadlines WHERE order_id = $1`
	if err := connect(t, databaseURL).QueryRow(t.Context(), query, placed.orderID).Scan(&slotStart); err != nil {
		t.Fatalf("querying slot: %v", err)
	}
	if !slotStart.Equal(rescheduled.slotStart) {
		t.Errorf("slot starts at %v, want %v", slotStart, rescheduled.slotStart)
	}
}

func TestOrderRescheduledDuringPublishingKeepsNewDeadline(t *testing.T) {
	databaseURL := servicetest.StartPostgres(t, name)
	tk := newTimekeeper(t, databaseURL)
	placed := newOrder(time.Now().Truncate(time.Second).Add(30 * time.Minute))
	rescheduled := placed.reschedule(placed.slotStart.Add(24 * time.Hour))
	process(t, tk, placed.event(orderPlaced))

	processed := make(chan error, 1)
	err := pgx.BeginFunc(t.Context(), tk.db, func(tx pgx.Tx) error {
		due, err := findDueDeadlines(t.Context(), tx, publishBatchSize)
		if err != nil {
			return err
		}
		record := newRecord(t, rescheduled.event(orderRescheduled))
		go func() { processed <- tk.processEvent(context.Background(), record) }()
		time.Sleep(500 * time.Millisecond)
		return deleteDeadlines(t.Context(), tx, due)
	})
	if err != nil {
		t.Fatalf("publishing: %v", err)
	}
	if err := <-processed; err != nil {
		t.Fatalf("rescheduling: %v", err)
	}
	waitForDeadlines(t, databaseURL, placed.orderID, pickingDue, pickupWindowClosed)
}

func TestTwoInstancesDoNotPublishSameDeadline(t *testing.T) {
	tk := newTimekeeper(t, servicetest.StartPostgres(t, name))
	process(t, tk, newOrder(time.Now().Add(-3*time.Hour)).event(orderPlaced))

	type result struct {
		due []deadline
		err error
	}
	second := make(chan result, 1)
	err := pgx.BeginFunc(t.Context(), tk.db, func(tx pgx.Tx) error {
		due, err := findDueDeadlines(t.Context(), tx, publishBatchSize)
		if err != nil {
			return err
		}
		if len(due) != 2 {
			t.Errorf("first instance found %d deadlines, want 2", len(due))
		}
		go func() {
			var r result
			r.err = pgx.BeginFunc(context.Background(), tk.db, func(tx pgx.Tx) error {
				var err error
				r.due, err = findDueDeadlines(context.Background(), tx, publishBatchSize)
				return err
			})
			second <- r
		}()
		time.Sleep(500 * time.Millisecond)
		return deleteDeadlines(t.Context(), tx, due)
	})
	if err != nil {
		t.Fatalf("publishing in first instance: %v", err)
	}
	if r := <-second; r.err != nil || len(r.due) != 0 {
		t.Errorf("second instance found %d deadlines, error = %v, want none", len(r.due), r.err)
	}
}

func TestDeadlineIsKeptWhileKafkaIsUnavailable(t *testing.T) {
	databaseURL := servicetest.StartPostgres(t, name)
	tk := newTimekeeper(t, databaseURL)
	o := newOrder(time.Now().Truncate(time.Second).Add(30 * time.Minute))
	process(t, tk, o.event(orderPlaced))

	producer, err := outbox.NewProducer([]string{servicetest.UnavailableKafka})
	if err != nil {
		t.Fatalf("creating producer: %v", err)
	}
	defer producer.Close()
	if published, err := tk.publishDueDeadlines(t.Context(), producer); err == nil {
		t.Errorf("published %d deadlines without Kafka", len(published))
	}
	waitForDeadlines(t, databaseURL, o.orderID, pickingDue, pickupWindowClosed)
}

func TestMetricsShowConsumedEventsAndLag(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	defer otel.SetMeterProvider(noop.NewMeterProvider())
	brokers := servicetest.StartKafka(t, ordersTopic, timekeeperTopic)
	databaseURL := servicetest.StartPostgres(t, name)
	servicetest.StartService(t, run, databaseURL, brokers)

	// While the first event cannot be processed, both contribute to the lag.
	execute(t, databaseURL, `ALTER TABLE deadlines RENAME TO unavailable`)
	o := newOrder(time.Now().Add(24 * time.Hour))
	o.publish(t, brokers, orderPlaced)
	o.cancel().publish(t, brokers, orderCanceled)
	waitForMetric(t, reader, "consumer.lag", 2)

	execute(t, databaseURL, `ALTER TABLE unavailable RENAME TO deadlines`)
	waitForMetric(t, reader, "consumer.lag", 0)
	waitForMetric(t, reader, "consumer.events.consumed", 2)
}

// newTimekeeper returns the service without any of its loops, so that a test can call its
// functions in a certain order.
func newTimekeeper(t *testing.T, databaseURL string) *timekeeper {
	t.Helper()
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatalf("connecting to database: %v", err)
	}
	t.Cleanup(db.Close)
	return &timekeeper{db: db, rules: defaultRules}
}

func process(t *testing.T, tk *timekeeper, event *ordersv1.OrderEvent) {
	t.Helper()
	if err := tk.processEvent(t.Context(), newRecord(t, event)); err != nil {
		t.Fatalf("processing %s: %v", event.GetMetadata().GetEventType(), err)
	}
}

// testOrder is an order as the orders service describes it in its events.
type testOrder struct {
	orderID   string
	version   int64
	slotStart time.Time
}

// newOrder returns the first version of an order.
func newOrder(slotStart time.Time) testOrder {
	return testOrder{orderID: uuid.NewString(), version: 1, slotStart: slotStart}
}

// reschedule returns the next version of the order, with a different slot.
func (o testOrder) reschedule(slotStart time.Time) testOrder {
	return testOrder{orderID: o.orderID, version: o.version + 1, slotStart: slotStart}
}

// cancel returns the next version of the order.
func (o testOrder) cancel() testOrder { return o.reschedule(o.slotStart) }

// slotEnd returns the end of the pickup slot, which lasts an hour.
func (o testOrder) slotEnd() time.Time { return o.slotStart.Add(time.Hour) }

// event returns a new event about the order.
func (o testOrder) event(eventType orderEventType) *ordersv1.OrderEvent {
	return &ordersv1.OrderEvent{
		Metadata: &commonv1.EventMetadata{
			EventId:       uuid.NewString(),
			EventType:     string(eventType),
			Version:       "1",
			SequenceNo:    o.version,
			Timestamp:     timestamppb.Now(),
			CorrelationId: uuid.NewString(),
			Source:        "orders",
		},
		OrderId:   o.orderID,
		SlotStart: timestamppb.New(o.slotStart),
		SlotEnd:   timestamppb.New(o.slotEnd()),
	}
}

// publish publishes a new event about the order, and returns it.
func (o testOrder) publish(t *testing.T, brokers string, eventType orderEventType) *ordersv1.OrderEvent {
	t.Helper()
	event := o.event(eventType)
	servicetest.Publish(t, brokers, ordersTopic, o.orderID, event)
	return event
}

// byOrder groups events by their key. Kafka preserves the order only within a partition,
// so events about different orders can arrive in any order.
func byOrder(t *testing.T, events []servicetest.EncodedEvent) map[string][]servicetest.EncodedEvent {
	t.Helper()
	groups := map[string][]servicetest.EncodedEvent{}
	for _, event := range events {
		groups[event.Key] = append(groups[event.Key], event)
	}
	return groups
}

// checkEvent checks that got is the event about a deadline of o, and that it was caused by
// the event cause.
func checkEvent(t *testing.T, got servicetest.EncodedEvent, wantType eventType, o testOrder, cause *ordersv1.OrderEvent) {
	t.Helper()
	if got.Topic != "timekeeper" || got.Key != o.orderID {
		t.Errorf("topic, key = %q, %q, want %q, %q", got.Topic, got.Key, "timekeeper", o.orderID)
	}
	if got.EventType != string(wantType) || got.SchemaName != "timekeeper.v1.DeadlineEvent" || got.SchemaVersion != "1" {
		t.Errorf("event type, schema name, schema version = %q, %q, %q, want %q, %q, %q",
			got.EventType, got.SchemaName, got.SchemaVersion, wantType, "timekeeper.v1.DeadlineEvent", "1")
	}
	if got.TraceParent != servicetest.DefaultTraceParent {
		t.Errorf("traceparent = %q, want %q", got.TraceParent, servicetest.DefaultTraceParent)
	}

	var event timekeeperv1.DeadlineEvent
	if err := proto.Unmarshal(got.Value, &event); err != nil {
		t.Fatalf("decoding event: %v", err)
	}
	// The ID is checked on its own and then copied to the expected event.
	eventID := event.GetMetadata().GetEventId()
	if _, err := uuid.Parse(eventID); err != nil || eventID == cause.GetMetadata().GetEventId() {
		t.Errorf("event ID = %q, want a UUID other than that of the cause", eventID)
	}
	dueAt := o.slotStart.Add(-defaultRules.leadTime)
	if wantType == pickupWindowClosed {
		dueAt = o.slotEnd().Add(defaultRules.gracePeriod)
	}
	want := &timekeeperv1.DeadlineEvent{
		Metadata: &commonv1.EventMetadata{
			EventId:       eventID,
			EventType:     string(wantType),
			Version:       "1",
			Timestamp:     timestamppb.New(dueAt),
			CorrelationId: cause.GetMetadata().GetCorrelationId(),
			CausationId:   cause.GetMetadata().GetEventId(),
			Source:        "timekeeper",
		},
		OrderId:   o.orderID,
		SlotStart: timestamppb.New(o.slotStart),
		SlotEnd:   timestamppb.New(o.slotEnd()),
	}
	if !proto.Equal(&event, want) {
		t.Errorf("event = %v, want %v", &event, want)
	}
}

// waitForDeadlines waits until want are the only deadlines of an order in the database.
func waitForDeadlines(t *testing.T, databaseURL, orderID string, want ...eventType) {
	t.Helper()
	db := connect(t, databaseURL)
	var got []eventType
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		rows, err := db.Query(t.Context(), `SELECT event_type FROM deadlines WHERE order_id = $1 ORDER BY due_at`, orderID)
		if err != nil {
			t.Fatalf("querying deadlines: %v", err)
		}
		got, err = pgx.CollectRows(rows, pgx.RowTo[eventType])
		if err != nil {
			t.Fatalf("reading deadlines: %v", err)
		}
		if slices.Equal(got, want) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("deadlines = %v, want %v", got, want)
}

func execute(t *testing.T, databaseURL, statement string) {
	t.Helper()
	if _, err := connect(t, databaseURL).Exec(t.Context(), statement); err != nil {
		t.Fatalf("executing %q: %v", statement, err)
	}
}

// connect opens a connection of the test's own, which is closed when the test ends.
func connect(t *testing.T, databaseURL string) *pgx.Conn {
	t.Helper()
	db, err := pgx.Connect(t.Context(), databaseURL)
	if err != nil {
		t.Fatalf("connecting to database: %v", err)
	}
	t.Cleanup(func() { db.Close(context.Background()) })
	return db
}

// waitForMetric waits until a metric has the value want for the topic "orders".
func waitForMetric(t *testing.T, reader sdkmetric.Reader, metric string, want int64) {
	t.Helper()
	var got []metricdata.DataPoint[int64]
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		got = collectMetric(t, reader, metric)
		if len(got) == 1 && got[0].Value == want {
			if topic, _ := got[0].Attributes.Value("topic"); topic.AsString() != "orders" {
				t.Errorf("topic of %s = %q, want %q", metric, topic.AsString(), "orders")
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%s = %+v, want %d", metric, got, want)
}

func collectMetric(t *testing.T, reader sdkmetric.Reader, metric string) []metricdata.DataPoint[int64] {
	t.Helper()
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &collected); err != nil {
		t.Fatalf("collecting metrics: %v", err)
	}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != metric {
				continue
			}
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				return data.DataPoints
			case metricdata.Gauge[int64]:
				return data.DataPoints
			}
		}
	}
	return nil
}
