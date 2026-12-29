// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/proto"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/api"
	commonv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/common/v1"
	customersv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/customers/v1"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/servicetest"
)

func TestRegisterEmitsEvent(t *testing.T) {
	brokers := servicetest.StartKafka(t, customersTopic)
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), brokers)

	var registered customer
	etag := send(t, http.MethodPost, serviceURL+"/customers",
		`{"name":"Ada Lovelace","email":"ada@example.com"}`, http.StatusCreated, &registered)
	if etag != `"1"` {
		t.Errorf("ETag = %s, want %s", etag, `"1"`)
	}

	want := customer{CustomerID: registered.CustomerID, Name: "Ada Lovelace", Email: "ada@example.com"}
	var stored customer
	send(t, http.MethodGet, serviceURL+"/customers/"+string(registered.CustomerID), "", http.StatusOK, &stored)
	if stored != want {
		t.Errorf("stored customer = %+v, want %+v", stored, want)
	}

	want.Version = 1
	checkEvent(t, servicetest.Consume(t, brokers, customersTopic, 1)[0], customerRegistered, want, api.Origin{})
}

func TestChangeContactDetailsEmitsEvents(t *testing.T) {
	brokers := servicetest.StartKafka(t, customersTopic)
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), brokers)

	var ada customer
	send(t, http.MethodPost, serviceURL+"/customers",
		`{"name":"Ada Byron","email":"ada@example.com"}`, http.StatusCreated, &ada)
	send(t, http.MethodPost, serviceURL+"/customers",
		`{"name":"Bob","email":"bob@example.com"}`, http.StatusCreated, nil)
	adaURL := serviceURL + "/customers/" + string(ada.CustomerID)

	change(t, adaURL, `"1"`, `{"name":"Ada Lovelace"}`, http.StatusOK, `"2"`)
	// None of these changes the customer, so none may emit an event. An event would
	// arrive before that of the last change and fail the comparison below.
	change(t, adaURL, `"2"`, `{"name":"Ada Lovelace"}`, http.StatusOK, `"2"`)
	change(t, adaURL, `"2"`, `{"email":"not an address"}`, http.StatusBadRequest, "")
	change(t, adaURL, `"2"`, `{"email":"bob@example.com"}`, http.StatusConflict, "")
	change(t, adaURL, `"1"`, `{"name":"Ada King"}`, http.StatusPreconditionFailed, "")
	change(t, adaURL, `"2"`, `{"email":"lovelace@example.com"}`, http.StatusOK, `"3"`)

	var stored customer
	if etag := send(t, http.MethodGet, adaURL, "", http.StatusOK, &stored); etag != `"3"` {
		t.Errorf("ETag = %s, want %s", etag, `"3"`)
	}
	if want := (customer{CustomerID: ada.CustomerID, Name: "Ada Lovelace", Email: "lovelace@example.com"}); stored != want {
		t.Errorf("stored customer = %+v, want %+v", stored, want)
	}

	// Kafka keeps the order only per key, so Bob's event can arrive at any point.
	var adaEvents []servicetest.EncodedEvent
	for _, event := range servicetest.Consume(t, brokers, customersTopic, 4) {
		if event.Key == string(ada.CustomerID) {
			adaEvents = append(adaEvents, event)
		}
	}
	wantEvents := []struct {
		eventType eventType
		customer  customer
	}{
		{customerRegistered, customer{CustomerID: ada.CustomerID, Name: "Ada Byron", Email: "ada@example.com", Version: 1}},
		{contactDetailsChanged, customer{CustomerID: ada.CustomerID, Name: "Ada Lovelace", Email: "ada@example.com", Version: 2}},
		{contactDetailsChanged, customer{CustomerID: ada.CustomerID, Name: "Ada Lovelace", Email: "lovelace@example.com", Version: 3}},
	}
	if len(adaEvents) != len(wantEvents) {
		t.Fatalf("got %d events for the customer, want %d", len(adaEvents), len(wantEvents))
	}
	for i, want := range wantEvents {
		checkEvent(t, adaEvents[i], want.eventType, want.customer, api.Origin{})
	}
}

func TestEventContainsOriginOfRequest(t *testing.T) {
	const (
		traceParent1 = "00-11111111111111111111111111111111-1111111111111111-01"
		traceParent2 = "00-22222222222222222222222222222222-2222222222222222-00"
	)
	brokers := servicetest.StartKafka(t, customersTopic)
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), brokers)

	created, err := servicetest.Request(t.Context(), http.MethodPost, serviceURL+"/customers",
		servicetest.Header{"X-Correlation-Id": "correlation-1", "X-Request-Id": "request-1", "traceparent": traceParent1},
		`{"name":"Ada Byron","email":"ada@example.com"}`)
	if err != nil {
		t.Fatalf("registering customer: %v", err)
	}
	if created.Status != http.StatusCreated {
		t.Fatalf("status = %d, want %d", created.Status, http.StatusCreated)
	}
	var ada customer
	if err := json.Unmarshal(created.Body, &ada); err != nil {
		t.Fatalf("decoding response: %v", err)
	}
	changed, err := servicetest.Request(t.Context(), http.MethodPatch, serviceURL+"/customers/"+string(ada.CustomerID),
		servicetest.Header{"If-Match": created.ETag, "X-Correlation-Id": "correlation-2", "X-Request-Id": "request-2", "traceparent": traceParent2},
		`{"name":"Ada Lovelace"}`)
	if err != nil {
		t.Fatalf("changing customer: %v", err)
	}
	if changed.Status != http.StatusOK {
		t.Fatalf("status = %d, want %d", changed.Status, http.StatusOK)
	}

	events := servicetest.Consume(t, brokers, customersTopic, 2)
	ada.Version = 1
	checkEvent(t, events[0], customerRegistered, ada,
		api.Origin{CorrelationID: "correlation-1", CausationID: "request-1", TraceParent: traceParent1})
	ada.Name, ada.Version = "Ada Lovelace", 2
	checkEvent(t, events[1], contactDetailsChanged, ada,
		api.Origin{CorrelationID: "correlation-2", CausationID: "request-2", TraceParent: traceParent2})
}

func TestConcurrentChangesArePublishedInOrder(t *testing.T) {
	const changes = 20
	brokers := servicetest.StartKafka(t, customersTopic)
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), brokers)

	var registered customer
	send(t, http.MethodPost, serviceURL+"/customers",
		`{"name":"Ada","email":"ada@example.com"}`, http.StatusCreated, &registered)
	customerURL := serviceURL + "/customers/" + string(registered.CustomerID)
	var wg sync.WaitGroup
	for i := range changes {
		wg.Go(func() {
			// Of several requests based on the same version, one succeeds. The others
			// are repeated with the new version, so that every change is made in the end.
			body := fmt.Sprintf(`{"name":"Ada %d"}`, i)
			status := http.StatusPreconditionFailed
			for status == http.StatusPreconditionFailed {
				current, err := servicetest.Request(t.Context(), http.MethodGet, customerURL, nil, "")
				if err != nil {
					t.Errorf("getting customer: %v", err)
					return
				}
				changed, err := servicetest.Request(t.Context(), http.MethodPatch, customerURL, servicetest.Header{"If-Match": current.ETag}, body)
				if err != nil {
					t.Errorf("changing customer: %v", err)
					return
				}
				status = changed.Status
			}
			if status != http.StatusOK {
				t.Errorf("status = %d, want %d", status, http.StatusOK)
			}
		})
	}
	wg.Wait()

	for i, encoded := range servicetest.Consume(t, brokers, customersTopic, changes+1) {
		var event customersv1.CustomerEvent
		if err := proto.Unmarshal(encoded.Value, &event); err != nil {
			t.Fatalf("decoding event %d: %v", i, err)
		}
		if got := event.GetMetadata().GetSequenceNo(); got != int64(i+1) {
			t.Errorf("event %d: sequence number = %d, want %d", i, got, i+1)
		}
	}
}

func TestConcurrentModificationIsRejectedWithoutEvent(t *testing.T) {
	databaseURL := servicetest.StartPostgres(t, name)
	serviceURL := servicetest.StartService(t, run, databaseURL, servicetest.UnavailableKafka)
	const id = "00000000-0000-0000-0000-000000000001"

	db, err := pgx.Connect(t.Context(), databaseURL)
	if err != nil {
		t.Fatalf("connecting to database: %v", err)
	}
	defer db.Close(context.Background())
	if _, err := db.Exec(t.Context(),
		`INSERT INTO customers (customer_id, name, email, version) VALUES ($1, 'Ada Byron', 'ada@example.com', 1)`, id); err != nil {
		t.Fatalf("inserting customer: %v", err)
	}

	// The test plays the part of another request. Its transaction stays open until
	// the service has read version 1 and waits to update it.
	other, err := db.Begin(t.Context())
	if err != nil {
		t.Fatalf("starting transaction: %v", err)
	}
	if _, err := other.Exec(t.Context(),
		`UPDATE customers SET name = 'Ada King', version = 2 WHERE customer_id = $1`, id); err != nil {
		t.Fatalf("changing customer: %v", err)
	}
	type result struct {
		response servicetest.Response
		err      error
	}
	results := make(chan result, 1)
	go func() {
		response, err := servicetest.Request(t.Context(), http.MethodPatch, serviceURL+"/customers/"+id, servicetest.Header{"If-Match": `"1"`}, `{"name":"Ada Lovelace"}`)
		results <- result{response, err}
	}()
	servicetest.WaitForBlockedUpdate(t, databaseURL, "customers")
	if err := other.Commit(t.Context()); err != nil {
		t.Fatalf("committing transaction: %v", err)
	}

	got := <-results
	if got.err != nil {
		t.Fatalf("changing customer: %v", got.err)
	}
	if got.response.Status != http.StatusPreconditionFailed {
		t.Errorf("status = %d, want %d", got.response.Status, http.StatusPreconditionFailed)
	}
	var stored customer
	send(t, http.MethodGet, serviceURL+"/customers/"+id, "", http.StatusOK, &stored)
	if stored.Name != "Ada King" {
		t.Errorf("name = %q, want that of the first change, %q", stored.Name, "Ada King")
	}
	// The other change was made by the test, without an event.
	if events := servicetest.CommittedEvents(t, databaseURL); len(events) != 0 {
		t.Errorf("got %d events, want none", len(events))
	}
}

func TestInvalidRegistrationIsRejectedWithoutEvent(t *testing.T) {
	databaseURL := servicetest.StartPostgres(t, name)
	serviceURL := servicetest.StartService(t, run, databaseURL, servicetest.UnavailableKafka)
	send(t, http.MethodPost, serviceURL+"/customers",
		`{"name":"Ada","email":"ada@example.com"}`, http.StatusCreated, nil)

	tests := []struct {
		name string
		body string
		want int
	}{
		{name: "malformed body", body: `{"name":`, want: http.StatusBadRequest},
		{name: "missing name", body: `{"email":"bob@example.com"}`, want: http.StatusBadRequest},
		{name: "invalid email", body: `{"name":"Bob","email":"bob"}`, want: http.StatusBadRequest},
		{name: "name with a NUL character", body: `{"name":"B\u0000b","email":"bob@example.com"}`, want: http.StatusBadRequest},
		{name: "email of another customer with a display name", body: `{"name":"Bob","email":"Ada <ada@example.com>"}`, want: http.StatusBadRequest},
		{name: "email of another customer", body: `{"name":"Bob","email":"ada@example.com"}`, want: http.StatusConflict},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			send(t, http.MethodPost, serviceURL+"/customers", test.body, test.want, nil)
			if events := servicetest.CommittedEvents(t, databaseURL); len(events) != 1 {
				t.Errorf("got %d events, want only that of the first registration", len(events))
			}
		})
	}
}

func TestChangeRequiresCurrentVersion(t *testing.T) {
	databaseURL := servicetest.StartPostgres(t, name)
	serviceURL := servicetest.StartService(t, run, databaseURL, servicetest.UnavailableKafka)
	var registered customer
	send(t, http.MethodPost, serviceURL+"/customers",
		`{"name":"Ada Byron","email":"ada@example.com"}`, http.StatusCreated, &registered)
	customerURL := serviceURL + "/customers/" + string(registered.CustomerID)
	change(t, customerURL, `"1"`, `{"name":"Ada Lovelace"}`, http.StatusOK, `"2"`)

	tests := []struct {
		name    string
		ifMatch string
		body    string
		want    int
	}{
		{name: "missing version", ifMatch: "", body: `{"name":"Ada King"}`, want: http.StatusPreconditionRequired},
		{name: "malformed version", ifMatch: "2", body: `{"name":"Ada King"}`, want: http.StatusBadRequest},
		{name: "outdated version", ifMatch: `"1"`, body: `{"name":"Ada King"}`, want: http.StatusPreconditionFailed},
		{name: "outdated version without a change", ifMatch: `"1"`, body: `{"name":"Ada Lovelace"}`, want: http.StatusPreconditionFailed},
		{name: "version that does not exist yet", ifMatch: `"3"`, body: `{"name":"Ada King"}`, want: http.StatusPreconditionFailed},
	}
	for _, test := range tests {
		t.Run(test.name+" is rejected without event", func(t *testing.T) {
			change(t, customerURL, test.ifMatch, test.body, test.want, "")

			var stored customer
			etag := send(t, http.MethodGet, customerURL, "", http.StatusOK, &stored)
			if stored.Name != "Ada Lovelace" || etag != `"2"` {
				t.Errorf("name, ETag = %q, %s, want %q, %s", stored.Name, etag, "Ada Lovelace", `"2"`)
			}
			if events := servicetest.CommittedEvents(t, databaseURL); len(events) != 2 {
				t.Errorf("got %d events, want only the 2 of the registration and the first change", len(events))
			}
		})
	}
}

func TestEventStaysInOutboxWhileKafkaIsUnavailable(t *testing.T) {
	databaseURL := servicetest.StartPostgres(t, name)
	serviceURL := servicetest.StartService(t, run, databaseURL, servicetest.UnavailableKafka)

	var registered customer
	send(t, http.MethodPost, serviceURL+"/customers",
		`{"name":"Ada","email":"ada@example.com"}`, http.StatusCreated, &registered)

	events := servicetest.CommittedEvents(t, databaseURL)
	if len(events) != 1 {
		t.Fatalf("got %d events in outbox, want 1", len(events))
	}
	registered.Version = 1
	checkEvent(t, events[0], customerRegistered, registered, api.Origin{})
}

func TestMetricsCountRequestsAndEvents(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	defer otel.SetMeterProvider(noop.NewMeterProvider())
	databaseURL := servicetest.StartPostgres(t, name)
	brokers := servicetest.StartKafka(t, customersTopic)

	t.Run("events that cannot be published are waiting in the outbox", func(t *testing.T) {
		serviceURL := servicetest.StartService(t, run, databaseURL, servicetest.UnavailableKafka)
		send(t, http.MethodPost, serviceURL+"/customers", `{"name":"Ada","email":"ada@example.com"}`, http.StatusCreated, nil)
		send(t, http.MethodPost, serviceURL+"/customers", `{"name":"Bob","email":"bob@example.com"}`, http.StatusCreated, nil)
		send(t, http.MethodPost, serviceURL+"/customers", `{}`, http.StatusBadRequest, nil)

		got := collectMetrics(t, reader)
		want := measurements{requests: map[string]uint64{"/customers 201": 2, "/customers 400": 1}, outboxSize: 2}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("metrics = %+v, want %+v", got, want)
		}
	})

	t.Run("published events are counted and the outbox is empty", func(t *testing.T) {
		servicetest.StartService(t, run, databaseURL, brokers)
		servicetest.Consume(t, brokers, customersTopic, 2)

		// The relay deletes the events shortly after Kafka has received them.
		deadline := time.Now().Add(5 * time.Second)
		got := collectMetrics(t, reader)
		for got.outboxSize != 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
			got = collectMetrics(t, reader)
		}
		if got.published != 2 || got.outboxSize != 0 {
			t.Errorf("published, outbox size = %d, %d, want 2, 0", got.published, got.outboxSize)
		}
	})
}

// measurements are the metrics of the customers service.
type measurements struct {
	// requests contains the number of requests by route and status.
	requests   map[string]uint64
	published  int64
	outboxSize int64
}

// collectMetrics reads the present state of the metrics.
func collectMetrics(t *testing.T, reader sdkmetric.Reader) measurements {
	t.Helper()
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &collected); err != nil {
		t.Fatalf("collecting metrics: %v", err)
	}
	result := measurements{requests: map[string]uint64{}}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Histogram[float64]:
				if m.Name != "http.server.request.duration" {
					continue
				}
				for _, point := range data.DataPoints {
					route, _ := point.Attributes.Value("http.route")
					status, _ := point.Attributes.Value("http.response.status_code")
					result.requests[fmt.Sprintf("%s %d", route.AsString(), status.AsInt64())] = point.Count
				}
			case metricdata.Sum[int64]:
				if m.Name == "outbox.events.published" {
					result.published = customersValue(t, data.DataPoints)
				}
			case metricdata.Gauge[int64]:
				if m.Name == "outbox.size" {
					result.outboxSize = customersValue(t, data.DataPoints)
				}
			}
		}
	}
	return result
}

// customersValue returns the value for the customers topic, which must be the only one.
func customersValue(t *testing.T, points []metricdata.DataPoint[int64]) int64 {
	t.Helper()
	if len(points) != 1 {
		t.Fatalf("got values for %d topics, want 1", len(points))
	}
	if topic, _ := points[0].Attributes.Value("topic"); topic.AsString() != "customers" {
		t.Fatalf("topic = %q, want %q", topic.AsString(), "customers")
	}
	return points[0].Value
}

func TestUnknownAndInvalidCustomerIDs(t *testing.T) {
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), servicetest.UnavailableKafka)
	tests := []struct {
		name string
		id   string
		want int
	}{
		{name: "unknown customer is not found", id: "00000000-0000-0000-0000-000000000001", want: http.StatusNotFound},
		{name: "malformed ID is rejected", id: "42", want: http.StatusBadRequest},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			send(t, http.MethodGet, serviceURL+"/customers/"+test.id, "", test.want, nil)
			change(t, serviceURL+"/customers/"+test.id, `"1"`, `{"name":"Ada"}`, test.want, "")
		})
	}
}

func TestProbesSucceedWhenDatabaseIsAvailable(t *testing.T) {
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), servicetest.UnavailableKafka)
	for _, path := range []string{"/livez", "/readyz"} {
		t.Run(path, func(t *testing.T) {
			send(t, http.MethodGet, serviceURL+path, "", http.StatusOK, nil)
		})
	}
}

// send sends a request, checks the status of the response, decodes its JSON body
// into result, unless result is nil, and returns its ETag.
func send(t *testing.T, method, url, body string, wantStatus int, result *customer) string {
	t.Helper()
	got, err := servicetest.Request(t.Context(), method, url, nil, body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	if got.Status != wantStatus {
		t.Fatalf("%s %s: status = %d, want %d", method, url, got.Status, wantStatus)
	}
	if result != nil {
		if err := json.Unmarshal(got.Body, result); err != nil {
			t.Fatalf("decoding response: %v", err)
		}
	}
	return got.ETag
}

// change sends a PATCH request, and checks the status and the ETag of the response.
func change(t *testing.T, url, ifMatch, body string, wantStatus int, wantETag string) {
	t.Helper()
	got, err := servicetest.Request(t.Context(), http.MethodPatch, url, servicetest.Header{"If-Match": ifMatch}, body)
	if err != nil {
		t.Fatalf("changing customer: %v", err)
	}
	if got.Status != wantStatus || got.ETag != wantETag {
		t.Fatalf("change %s: status, ETag = %d, %q, want %d, %q", body, got.Status, got.ETag, wantStatus, wantETag)
	}
}

// checkEvent compares all parts of an event with what is expected for c, the
// state of the customer after the change. If wantOrigin has no correlation ID, the
// event is expected to start a new correlation. If it has no traceparent, the event is
// expected to have that of requests which do not state another.
func checkEvent(t *testing.T, got servicetest.EncodedEvent, wantType eventType, c customer, wantOrigin api.Origin) {
	t.Helper()
	if got.Topic != "customers" || got.Key != string(c.CustomerID) {
		t.Errorf("topic, key = %q, %q, want %q, %q", got.Topic, got.Key, "customers", c.CustomerID)
	}
	if got.EventType != string(wantType) || got.SchemaName != "customers.v1.CustomerEvent" || got.SchemaVersion != "1" {
		t.Errorf("event type, schema name, schema version = %q, %q, %q, want %q, %q, %q",
			got.EventType, got.SchemaName, got.SchemaVersion, wantType, "customers.v1.CustomerEvent", "1")
	}
	if wantOrigin.TraceParent == "" {
		wantOrigin.TraceParent = servicetest.DefaultTraceParent
	}
	if got.TraceParent != string(wantOrigin.TraceParent) {
		t.Errorf("traceparent = %q, want %q", got.TraceParent, wantOrigin.TraceParent)
	}

	var event customersv1.CustomerEvent
	if err := proto.Unmarshal(got.Value, &event); err != nil {
		t.Fatalf("decoding event: %v", err)
	}
	// The ID and the timestamp are different for every event, so they are checked
	// on their own and then copied to the expected event.
	eventID := event.GetMetadata().GetEventId()
	if _, err := uuid.Parse(eventID); err != nil {
		t.Errorf("event ID = %q, want a UUID", eventID)
	}
	timestamp := event.GetMetadata().GetTimestamp()
	if age := time.Since(timestamp.AsTime()); age < 0 || age > time.Minute {
		t.Errorf("timestamp = %v, want the time of the request", timestamp.AsTime())
	}
	if wantOrigin.CorrelationID == "" {
		newID := event.GetMetadata().GetCorrelationId()
		if _, err := uuid.Parse(newID); err != nil || newID == string(c.CustomerID) {
			t.Errorf("correlation ID = %q, want a new UUID", newID)
		}
		wantOrigin.CorrelationID = api.CorrelationID(newID)
	}
	want := &customersv1.CustomerEvent{
		Metadata: &commonv1.EventMetadata{
			EventId:       eventID,
			EventType:     string(wantType),
			Version:       "1",
			SequenceNo:    int64(c.Version),
			Timestamp:     timestamp,
			CorrelationId: string(wantOrigin.CorrelationID),
			CausationId:   string(wantOrigin.CausationID),
			Source:        "customers",
		},
		CustomerId: string(c.CustomerID),
		Name:       c.Name,
		Email:      c.Email,
	}
	if !proto.Equal(&event, want) {
		t.Errorf("event = %v, want %v", &event, want)
	}
}
