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
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/api"
	commonv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/common/v1"
	ordersv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/orders/v1"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/servicetest"
)

// The customer and the products in the test orders. The products are among those that
// schema.sql creates.
const (
	customerID = "00000000-0000-0000-0000-00000000000a"
	milkID     = "00000000-0000-0000-0000-000000000001"
	applesID   = "00000000-0000-0000-0000-000000000004"
)

// linesJSON are the lines of a valid order.
const linesJSON = `[{"product_id":"` + milkID + `","quantity":2},{"product_id":"` + applesID + `","quantity":750}]`

// orderedLines are the lines of the response to an order with linesJSON.
func orderedLines() []*orderedLineJSON {
	return []*orderedLineJSON{
		{ProductID: milkID, ProductName: "Whole milk, 1 l", Quantity: 2, UnitPriceCents: 129},
		{ProductID: applesID, ProductName: "Apples", Quantity: 750, UnitPriceCents: 299, Weighed: true},
	}
}

// orderedTotal is the estimated total of an order with linesJSON.
const orderedTotal = 2*129 + 224

func TestPlaceOrderEmitsEvent(t *testing.T) {
	brokers := servicetest.StartKafka(t, ordersTopic)
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), brokers)
	slot := slotTomorrow(0)

	var placed orderResponse
	etag := send(t, http.MethodPost, serviceURL+"/orders", "", orderJSON(slot), http.StatusCreated, &placed)
	if etag != `"1"` {
		t.Errorf("ETag = %s, want %s", etag, `"1"`)
	}
	want := orderResponse{
		OrderID: placed.OrderID, CustomerID: customerID, Status: "placed",
		SlotStart: slot, SlotEnd: slot.Add(time.Hour),
		EstimatedTotalCents: orderedTotal, Lines: orderedLines(),
	}
	checkOrder(t, placed, want)

	var stored orderResponse
	if etag := send(t, http.MethodGet, serviceURL+"/orders/"+placed.OrderID, "", "", http.StatusOK, &stored); etag != `"1"` {
		t.Errorf("ETag = %s, want %s", etag, `"1"`)
	}
	checkOrder(t, stored, want)

	checkEvent(t, servicetest.Consume(t, brokers, ordersTopic, 1)[0], orderPlaced, want, 1, api.Origin{})
}

func TestChangesEmitEvents(t *testing.T) {
	brokers := servicetest.StartKafka(t, ordersTopic)
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), brokers)

	var placed orderResponse
	send(t, http.MethodPost, serviceURL+"/orders", "", orderJSON(slotTomorrow(0)), http.StatusCreated, &placed)
	orderURL := serviceURL + "/orders/" + placed.OrderID

	change(t, orderURL+"/reschedule", `"1"`, slotJSON(slotTomorrow(3)), http.StatusOK, `"2"`)
	// None of these changes the order, so none may emit an event. An event would arrive
	// before that of the last change and fail the comparison below.
	change(t, orderURL+"/reschedule", `"2"`, slotJSON(slotTomorrow(3)), http.StatusOK, `"2"`)
	change(t, orderURL+"/reschedule", `"1"`, slotJSON(slotTomorrow(5)), http.StatusPreconditionFailed, "")
	change(t, orderURL+"/reschedule", `"2"`, `{}`, http.StatusBadRequest, "")
	change(t, orderURL+"/cancel", `"1"`, "", http.StatusPreconditionFailed, "")
	change(t, orderURL+"/cancel", `"2"`, "", http.StatusOK, `"3"`)
	change(t, orderURL+"/cancel", `"3"`, "", http.StatusOK, `"3"`)
	change(t, orderURL+"/reschedule", `"3"`, slotJSON(slotTomorrow(5)), http.StatusConflict, "")

	rescheduled := placed
	rescheduled.SlotStart, rescheduled.SlotEnd = slotTomorrow(3), slotTomorrow(4)
	canceled := rescheduled
	canceled.Status = "canceled"
	var stored orderResponse
	if etag := send(t, http.MethodGet, orderURL, "", "", http.StatusOK, &stored); etag != `"3"` {
		t.Errorf("ETag = %s, want %s", etag, `"3"`)
	}
	checkOrder(t, stored, canceled)

	events := servicetest.Consume(t, brokers, ordersTopic, 3)
	checkEvent(t, events[0], orderPlaced, placed, 1, api.Origin{})
	checkEvent(t, events[1], orderRescheduled, rescheduled, 2, api.Origin{})
	checkEvent(t, events[2], orderCanceled, canceled, 3, api.Origin{})
}

func TestEventContainsOriginOfRequest(t *testing.T) {
	const (
		traceParent1 = "00-11111111111111111111111111111111-1111111111111111-01"
		traceParent2 = "00-22222222222222222222222222222222-2222222222222222-00"
	)
	databaseURL := servicetest.StartPostgres(t, name)
	serviceURL := servicetest.StartService(t, run, databaseURL, servicetest.UnavailableKafka)

	created, err := servicetest.Request(t.Context(), http.MethodPost, serviceURL+"/orders",
		servicetest.Header{"X-Correlation-Id": "correlation-1", "X-Request-Id": "request-1", "traceparent": traceParent1},
		orderJSON(slotTomorrow(0)))
	if err != nil {
		t.Fatalf("placing order: %v", err)
	}
	if created.Status != http.StatusCreated {
		t.Fatalf("status = %d, want %d", created.Status, http.StatusCreated)
	}
	var placed orderResponse
	if err := json.Unmarshal(created.Body, &placed); err != nil {
		t.Fatalf("decoding response: %v", err)
	}
	changed, err := servicetest.Request(t.Context(), http.MethodPost, serviceURL+"/orders/"+placed.OrderID+"/cancel",
		servicetest.Header{"If-Match": created.ETag, "X-Correlation-Id": "correlation-2", "X-Request-Id": "request-2", "traceparent": traceParent2}, "")
	if err != nil {
		t.Fatalf("canceling order: %v", err)
	}
	if changed.Status != http.StatusOK {
		t.Fatalf("status = %d, want %d", changed.Status, http.StatusOK)
	}

	events := servicetest.CommittedEvents(t, databaseURL)
	if len(events) != 2 {
		t.Fatalf("got %d events in outbox, want 2", len(events))
	}
	checkEvent(t, events[0], orderPlaced, placed, 1,
		api.Origin{CorrelationID: "correlation-1", CausationID: "request-1", TraceParent: traceParent1})
	placed.Status = "canceled"
	checkEvent(t, events[1], orderCanceled, placed, 2,
		api.Origin{CorrelationID: "correlation-2", CausationID: "request-2", TraceParent: traceParent2})
}

func TestOrderWithoutSlotReceivesEarliest(t *testing.T) {
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), servicetest.UnavailableKafka)

	before := hourly.earliestSlot(time.Now())
	placed := placeWithoutSlot(t, serviceURL)
	after := hourly.earliestSlot(time.Now())
	// The two differ if the hour has changed in the meantime.
	if !placed.SlotStart.Equal(before.start) && !placed.SlotStart.Equal(after.start) {
		t.Errorf("slot starts at %v, want %v", placed.SlotStart, after.start)
	}
}

func TestOrderIsDueWithinMinutesWithShortSlots(t *testing.T) {
	t.Setenv("SLOT_DURATION", "2m")
	t.Setenv("SLOT_MIN_NOTICE", "1m")
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), servicetest.UnavailableKafka)

	placed := placeWithoutSlot(t, serviceURL)
	if notice := time.Until(placed.SlotStart); notice > 3*time.Minute {
		t.Errorf("slot starts in %v, want at most 3 minutes", notice)
	}
	if duration := placed.SlotEnd.Sub(placed.SlotStart); duration != 2*time.Minute {
		t.Errorf("slot lasts %v, want 2 minutes", duration)
	}
	var stored orderResponse
	send(t, http.MethodGet, serviceURL+"/orders/"+placed.OrderID, "", "", http.StatusOK, &stored)
	checkOrder(t, stored, placed)
}

func TestConcurrentModificationIsRejectedWithoutEvent(t *testing.T) {
	databaseURL := servicetest.StartPostgres(t, name)
	serviceURL := servicetest.StartService(t, run, databaseURL, servicetest.UnavailableKafka)
	var placed orderResponse
	send(t, http.MethodPost, serviceURL+"/orders", "", orderJSON(slotTomorrow(0)), http.StatusCreated, &placed)
	orderURL := serviceURL + "/orders/" + placed.OrderID

	// The test plays the part of another request, which cancels the order. Its
	// transaction stays open until the service has read version 1 and waits to update it.
	db, err := pgx.Connect(t.Context(), databaseURL)
	if err != nil {
		t.Fatalf("connecting to database: %v", err)
	}
	defer db.Close(context.Background())
	other, err := db.Begin(t.Context())
	if err != nil {
		t.Fatalf("starting transaction: %v", err)
	}
	if _, err := other.Exec(t.Context(),
		`UPDATE orders SET status = 'canceled', version = 2 WHERE order_id = $1`, placed.OrderID); err != nil {
		t.Fatalf("changing order: %v", err)
	}
	type result struct {
		response servicetest.Response
		err      error
	}
	results := make(chan result, 1)
	go func() {
		response, err := servicetest.Request(t.Context(), http.MethodPost, orderURL+"/reschedule",
			servicetest.Header{"If-Match": `"1"`}, slotJSON(slotTomorrow(3)))
		results <- result{response, err}
	}()
	servicetest.WaitForBlockedUpdate(t, databaseURL, "orders")
	if err := other.Commit(t.Context()); err != nil {
		t.Fatalf("committing transaction: %v", err)
	}

	got := <-results
	if got.err != nil {
		t.Fatalf("rescheduling order: %v", got.err)
	}
	if got.response.Status != http.StatusPreconditionFailed {
		t.Errorf("status = %d, want %d", got.response.Status, http.StatusPreconditionFailed)
	}
	want := placed
	want.Status = "canceled"
	var stored orderResponse
	send(t, http.MethodGet, orderURL, "", "", http.StatusOK, &stored)
	checkOrder(t, stored, want)
	// The other change was made by the test, without an event.
	if events := servicetest.CommittedEvents(t, databaseURL); len(events) != 1 {
		t.Errorf("got %d events, want only that of the placement", len(events))
	}
}

func TestInvalidOrderIsRejectedWithoutEvent(t *testing.T) {
	databaseURL := servicetest.StartPostgres(t, name)
	serviceURL := servicetest.StartService(t, run, databaseURL, servicetest.UnavailableKafka)

	order := func(customerID, lines string) string {
		return `{"customer_id":"` + customerID + `","lines":` + lines + `}`
	}
	line := func(productID string, quantity string) string {
		return `{"product_id":"` + productID + `","quantity":` + quantity + `}`
	}
	tests := []struct {
		name string
		body string
	}{
		{name: "malformed body", body: `{"customer_id":`},
		{name: "missing customer", body: `{"lines":` + linesJSON + `}`},
		{name: "invalid customer ID", body: order("42", linesJSON)},
		{name: "missing lines", body: `{"customer_id":"` + customerID + `"}`},
		{name: "too many lines", body: order(customerID, `[`+strings.Repeat(line(milkID, "1")+",", maxLines)+line(milkID, "1")+`]`)},
		{name: "invalid product ID", body: order(customerID, `[`+line("milk", "1")+`]`)},
		{name: "unknown product", body: order(customerID, `[`+line(customerID, "1")+`]`)},
		{name: "product that appears twice", body: order(customerID, `[`+line(milkID, "1")+`,`+line(milkID, "2")+`]`)},
		{name: "quantity of zero", body: order(customerID, `[`+line(milkID, "0")+`]`)},
		{name: "quantity that is too large for the type", body: order(customerID, `[`+line(milkID, "2147483648")+`]`)},
		{name: "slot in the past", body: orderJSON(slotTomorrow(-48))},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			send(t, http.MethodPost, serviceURL+"/orders", "", test.body, http.StatusBadRequest, nil)
			if events := servicetest.CommittedEvents(t, databaseURL); len(events) != 0 {
				t.Errorf("got %d events, want none", len(events))
			}
		})
	}
}

func TestUnknownOrdersAndInvalidRequests(t *testing.T) {
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), servicetest.UnavailableKafka)
	const unknownID = "00000000-0000-0000-0000-000000000001"
	tests := []struct {
		name    string
		id      string
		ifMatch string
		want    int
	}{
		{name: "unknown order is not found", id: unknownID, ifMatch: `"1"`, want: http.StatusNotFound},
		{name: "malformed ID is rejected", id: "42", ifMatch: `"1"`, want: http.StatusBadRequest},
		{name: "missing version is rejected", id: unknownID, want: http.StatusPreconditionRequired},
		{name: "malformed version is rejected", id: unknownID, ifMatch: "1", want: http.StatusBadRequest},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			change(t, serviceURL+"/orders/"+test.id+"/reschedule", test.ifMatch, slotJSON(slotTomorrow(0)), test.want, "")
			change(t, serviceURL+"/orders/"+test.id+"/cancel", test.ifMatch, "", test.want, "")
		})
	}
	send(t, http.MethodGet, serviceURL+"/orders/"+unknownID, "", "", http.StatusNotFound, nil)
	send(t, http.MethodGet, serviceURL+"/orders/42", "", "", http.StatusBadRequest, nil)
}

func TestListProducts(t *testing.T) {
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), servicetest.UnavailableKafka)
	got, err := servicetest.Request(t.Context(), http.MethodGet, serviceURL+"/products", nil, "")
	if err != nil {
		t.Fatalf("listing products: %v", err)
	}
	if got.Status != http.StatusOK {
		t.Fatalf("status = %d, want %d", got.Status, http.StatusOK)
	}
	var products []productResponse
	if err := json.Unmarshal(got.Body, &products); err != nil {
		t.Fatalf("decoding response: %v", err)
	}
	if len(products) != 6 {
		t.Fatalf("got %d products, want 6", len(products))
	}
	// They are sorted by name.
	if want := (productResponse{ProductID: applesID, Name: "Apples", UnitPriceCents: 299, Weighed: true}); products[0] != want {
		t.Errorf("first product = %+v, want %+v", products[0], want)
	}
}

func TestProbesSucceedWhenDatabaseIsAvailable(t *testing.T) {
	serviceURL := servicetest.StartService(t, run, servicetest.StartPostgres(t, name), servicetest.UnavailableKafka)
	for _, path := range []string{"/livez", "/readyz"} {
		t.Run(path, func(t *testing.T) {
			send(t, http.MethodGet, serviceURL+path, "", "", http.StatusOK, nil)
		})
	}
}

// placeWithoutSlot places an order that does not state a slot.
func placeWithoutSlot(t *testing.T, serviceURL string) orderResponse {
	t.Helper()
	var placed orderResponse
	send(t, http.MethodPost, serviceURL+"/orders", "",
		`{"customer_id":"`+customerID+`","lines":`+linesJSON+`}`, http.StatusCreated, &placed)
	return placed
}

// slotTomorrow returns the start of a slot, the given number of hours after this time
// tomorrow.
func slotTomorrow(hours int) time.Time {
	return testStart.Add(time.Duration(24+hours) * time.Hour)
}

// testStart is the hour in which the tests started. It is determined only once, so that
// the slots remain the same should the hour change during a test.
var testStart = time.Now().UTC().Truncate(time.Hour)

func orderJSON(slotStart time.Time) string {
	return fmt.Sprintf(`{"customer_id":%q,"lines":%s,"slot_start":%q}`, customerID, linesJSON, slotStart.Format(time.RFC3339))
}

func slotJSON(slotStart time.Time) string {
	return fmt.Sprintf(`{"slot_start":%q}`, slotStart.Format(time.RFC3339))
}

// send sends a request, checks the status of the response, decodes its JSON body
// into result, unless result is nil, and returns its ETag.
func send(t *testing.T, method, url, ifMatch, body string, wantStatus int, result *orderResponse) string {
	t.Helper()
	got, err := servicetest.Request(t.Context(), method, url, servicetest.Header{"If-Match": ifMatch}, body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	if got.Status != wantStatus {
		t.Fatalf("%s %s: status = %d, want %d: %s", method, url, got.Status, wantStatus, got.Body)
	}
	if result != nil {
		if err := json.Unmarshal(got.Body, result); err != nil {
			t.Fatalf("decoding response: %v", err)
		}
	}
	return got.ETag
}

// change sends a request to change an order, and checks the status and the ETag of the
// response.
func change(t *testing.T, url, ifMatch, body string, wantStatus int, wantETag string) {
	t.Helper()
	if etag := send(t, http.MethodPost, url, ifMatch, body, wantStatus, nil); etag != wantETag {
		t.Fatalf("POST %s: ETag = %q, want %q", url, etag, wantETag)
	}
}

// checkOrder compares an order in a response with what is expected.
func checkOrder(t *testing.T, got, want orderResponse) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("order = %+v, want %+v", got, want)
	}
}

// checkEvent compares all parts of an event with what is expected for o, the state of
// the order after the change. If wantOrigin has no correlation ID, the event is
// expected to start a new correlation. If it has no traceparent, the event is expected
// to have that of requests which do not state another.
func checkEvent(t *testing.T, got servicetest.EncodedEvent, wantType eventType, o orderResponse, wantVersion int64, wantOrigin api.Origin) {
	t.Helper()
	if got.Topic != "orders" || got.Key != o.OrderID {
		t.Errorf("topic, key = %q, %q, want %q, %q", got.Topic, got.Key, "orders", o.OrderID)
	}
	if got.EventType != string(wantType) || got.SchemaName != "orders.v1.OrderEvent" || got.SchemaVersion != "1" {
		t.Errorf("event type, schema name, schema version = %q, %q, %q, want %q, %q, %q",
			got.EventType, got.SchemaName, got.SchemaVersion, wantType, "orders.v1.OrderEvent", "1")
	}
	if wantOrigin.TraceParent == "" {
		wantOrigin.TraceParent = servicetest.DefaultTraceParent
	}
	if got.TraceParent != string(wantOrigin.TraceParent) {
		t.Errorf("traceparent = %q, want %q", got.TraceParent, wantOrigin.TraceParent)
	}

	var event ordersv1.OrderEvent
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
		if _, err := uuid.Parse(newID); err != nil || newID == o.OrderID || newID == o.CustomerID {
			t.Errorf("correlation ID = %q, want a new UUID", newID)
		}
		wantOrigin.CorrelationID = api.CorrelationID(newID)
	}
	want := &ordersv1.OrderEvent{
		Metadata: &commonv1.EventMetadata{
			EventId:       eventID,
			EventType:     string(wantType),
			Version:       "1",
			SequenceNo:    wantVersion,
			Timestamp:     timestamp,
			CorrelationId: string(wantOrigin.CorrelationID),
			CausationId:   string(wantOrigin.CausationID),
			Source:        "orders",
		},
		OrderId:             o.OrderID,
		CustomerId:          o.CustomerID,
		Status:              o.Status,
		SlotStart:           timestamppb.New(o.SlotStart),
		SlotEnd:             timestamppb.New(o.SlotEnd),
		EstimatedTotalCents: o.EstimatedTotalCents,
		Lines: []*ordersv1.OrderLine{
			{ProductId: milkID, ProductName: "Whole milk, 1 l", Quantity: 2, UnitPriceCents: 129},
			{ProductId: applesID, ProductName: "Apples", Quantity: 750, UnitPriceCents: 299, Weighed: true},
		},
	}
	if !proto.Equal(&event, want) {
		t.Errorf("event = %v, want %v", &event, want)
	}
}
