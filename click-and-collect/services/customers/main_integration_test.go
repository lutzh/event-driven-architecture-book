//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/common/v1"
	customersv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/customers/v1"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/web"
)

func TestRegisterEmitsEvent(t *testing.T) {
	brokers := startKafka(t)
	serviceURL := startService(t, startPostgres(t), brokers)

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
	checkEvent(t, fromRecord(consume(t, brokers, 1)[0]), customerRegistered, want, web.Origin{})
}

func TestChangeContactDetailsEmitsEvents(t *testing.T) {
	brokers := startKafka(t)
	serviceURL := startService(t, startPostgres(t), brokers)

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
	var adaEvents []encodedEvent
	for _, record := range consume(t, brokers, 4) {
		if string(record.Key) == string(ada.CustomerID) {
			adaEvents = append(adaEvents, fromRecord(record))
		}
	}
	wantEvents := []struct {
		eventType eventType
		customer  customer
	}{
		{customerRegistered, customer{CustomerID: ada.CustomerID, Name: "Ada Byron", Email: "ada@example.com", Version: 1}},
		{customerContactDetailsChanged, customer{CustomerID: ada.CustomerID, Name: "Ada Lovelace", Email: "ada@example.com", Version: 2}},
		{customerContactDetailsChanged, customer{CustomerID: ada.CustomerID, Name: "Ada Lovelace", Email: "lovelace@example.com", Version: 3}},
	}
	if len(adaEvents) != len(wantEvents) {
		t.Fatalf("got %d events for the customer, want %d", len(adaEvents), len(wantEvents))
	}
	for i, want := range wantEvents {
		checkEvent(t, adaEvents[i], want.eventType, want.customer, web.Origin{})
	}
}

func TestEventContainsOriginOfRequest(t *testing.T) {
	const (
		traceParent1 = "00-11111111111111111111111111111111-1111111111111111-01"
		traceParent2 = "00-22222222222222222222222222222222-2222222222222222-00"
	)
	brokers := startKafka(t)
	serviceURL := startService(t, startPostgres(t), brokers)

	created, err := request(t.Context(), http.MethodPost, serviceURL+"/customers",
		header{"X-Correlation-Id": "correlation-1", "X-Request-Id": "request-1", "traceparent": traceParent1},
		`{"name":"Ada Byron","email":"ada@example.com"}`)
	if err != nil {
		t.Fatalf("registering customer: %v", err)
	}
	if created.status != http.StatusCreated {
		t.Fatalf("status = %d, want %d", created.status, http.StatusCreated)
	}
	var ada customer
	if err := json.Unmarshal(created.body, &ada); err != nil {
		t.Fatalf("decoding response: %v", err)
	}
	changed, err := request(t.Context(), http.MethodPatch, serviceURL+"/customers/"+string(ada.CustomerID),
		header{"If-Match": created.etag, "X-Correlation-Id": "correlation-2", "X-Request-Id": "request-2", "traceparent": traceParent2},
		`{"name":"Ada Lovelace"}`)
	if err != nil {
		t.Fatalf("changing customer: %v", err)
	}
	if changed.status != http.StatusOK {
		t.Fatalf("status = %d, want %d", changed.status, http.StatusOK)
	}

	records := consume(t, brokers, 2)
	ada.Version = 1
	checkEvent(t, fromRecord(records[0]), customerRegistered, ada,
		web.Origin{CorrelationID: "correlation-1", CausationID: "request-1", TraceParent: traceParent1})
	ada.Name, ada.Version = "Ada Lovelace", 2
	checkEvent(t, fromRecord(records[1]), customerContactDetailsChanged, ada,
		web.Origin{CorrelationID: "correlation-2", CausationID: "request-2", TraceParent: traceParent2})
}

func TestConcurrentChangesArePublishedInOrder(t *testing.T) {
	const changes = 20
	brokers := startKafka(t)
	serviceURL := startService(t, startPostgres(t), brokers)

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
				current, err := request(t.Context(), http.MethodGet, customerURL, nil, "")
				if err != nil {
					t.Errorf("getting customer: %v", err)
					return
				}
				changed, err := request(t.Context(), http.MethodPatch, customerURL, header{"If-Match": current.etag}, body)
				if err != nil {
					t.Errorf("changing customer: %v", err)
					return
				}
				status = changed.status
			}
			if status != http.StatusOK {
				t.Errorf("status = %d, want %d", status, http.StatusOK)
			}
		})
	}
	wg.Wait()

	for i, record := range consume(t, brokers, changes+1) {
		var event customersv1.CustomerEvent
		if err := proto.Unmarshal(record.Value, &event); err != nil {
			t.Fatalf("decoding event %d: %v", i, err)
		}
		if got := event.GetMetadata().GetSequenceNo(); got != int64(i+1) {
			t.Errorf("event %d: sequence number = %d, want %d", i, got, i+1)
		}
	}
}

func TestConcurrentModificationIsRejectedWithoutEvent(t *testing.T) {
	databaseURL := startPostgres(t)
	serviceURL := startService(t, databaseURL, unavailableKafka)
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
		response response
		err      error
	}
	results := make(chan result, 1)
	go func() {
		response, err := request(t.Context(), http.MethodPatch, serviceURL+"/customers/"+id, header{"If-Match": `"1"`}, `{"name":"Ada Lovelace"}`)
		results <- result{response, err}
	}()
	waitForBlockedUpdate(t, databaseURL)
	if err := other.Commit(t.Context()); err != nil {
		t.Fatalf("committing transaction: %v", err)
	}

	got := <-results
	if got.err != nil {
		t.Fatalf("changing customer: %v", got.err)
	}
	if got.response.status != http.StatusPreconditionFailed {
		t.Errorf("status = %d, want %d", got.response.status, http.StatusPreconditionFailed)
	}
	var stored customer
	send(t, http.MethodGet, serviceURL+"/customers/"+id, "", http.StatusOK, &stored)
	if stored.Name != "Ada King" {
		t.Errorf("name = %q, want that of the first change, %q", stored.Name, "Ada King")
	}
	// The other change was made by the test, without an event.
	if events := committedEvents(t, databaseURL); len(events) != 0 {
		t.Errorf("got %d events, want none", len(events))
	}
}

func TestInvalidRegistrationIsRejectedWithoutEvent(t *testing.T) {
	databaseURL := startPostgres(t)
	serviceURL := startService(t, databaseURL, unavailableKafka)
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
			if events := committedEvents(t, databaseURL); len(events) != 1 {
				t.Errorf("got %d events, want only that of the first registration", len(events))
			}
		})
	}
}

func TestChangeRequiresCurrentVersion(t *testing.T) {
	databaseURL := startPostgres(t)
	serviceURL := startService(t, databaseURL, unavailableKafka)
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
			if events := committedEvents(t, databaseURL); len(events) != 2 {
				t.Errorf("got %d events, want only the 2 of the registration and the first change", len(events))
			}
		})
	}
}

func TestEventStaysInOutboxWhileKafkaIsUnavailable(t *testing.T) {
	databaseURL := startPostgres(t)
	serviceURL := startService(t, databaseURL, unavailableKafka)

	var registered customer
	send(t, http.MethodPost, serviceURL+"/customers",
		`{"name":"Ada","email":"ada@example.com"}`, http.StatusCreated, &registered)

	events := committedEvents(t, databaseURL)
	if len(events) != 1 {
		t.Fatalf("got %d events in outbox, want 1", len(events))
	}
	registered.Version = 1
	checkEvent(t, events[0], customerRegistered, registered, web.Origin{})
}

func TestUnknownAndInvalidCustomerIDs(t *testing.T) {
	serviceURL := startService(t, startPostgres(t), unavailableKafka)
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
	serviceURL := startService(t, startPostgres(t), unavailableKafka)
	for _, path := range []string{"/livez", "/readyz"} {
		t.Run(path, func(t *testing.T) {
			send(t, http.MethodGet, serviceURL+path, "", http.StatusOK, nil)
		})
	}
}

// unavailableKafka is an address where no broker listens.
const unavailableKafka = "127.0.0.1:1"

var httpClient = &http.Client{Timeout: 10 * time.Second}

// response is the part of an HTTP response that the tests examine.
type response struct {
	status int
	etag   string
	body   []byte
}

// header contains the headers of a request. Those that are empty are not sent.
type header map[string]string

// defaultTraceParent is the traceparent of all requests that do not state another.
const defaultTraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// request sends a request, always with a traceparent. It may be called from any
// goroutine, as it leaves it to the caller to fail the test.
func request(ctx context.Context, method, url string, header header, body string) (response, error) {
	request, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
	if err != nil {
		return response{}, fmt.Errorf("creating request: %w", err)
	}
	request.Header.Set("traceparent", defaultTraceParent)
	for key, value := range header {
		if value != "" {
			request.Header.Set(key, value)
		}
	}
	received, err := httpClient.Do(request)
	if err != nil {
		return response{}, err
	}
	defer received.Body.Close()
	receivedBody, err := io.ReadAll(received.Body)
	if err != nil {
		return response{}, fmt.Errorf("reading response: %w", err)
	}
	return response{status: received.StatusCode, etag: received.Header.Get("ETag"), body: receivedBody}, nil
}

// send sends a request, checks the status of the response, decodes its JSON body
// into result, unless result is nil, and returns its ETag.
func send(t *testing.T, method, url, body string, wantStatus int, result *customer) string {
	t.Helper()
	got, err := request(t.Context(), method, url, nil, body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	if got.status != wantStatus {
		t.Fatalf("%s %s: status = %d, want %d", method, url, got.status, wantStatus)
	}
	if result != nil {
		if err := json.Unmarshal(got.body, result); err != nil {
			t.Fatalf("decoding response: %v", err)
		}
	}
	return got.etag
}

// change sends a PATCH request, and checks the status and the ETag of the response.
func change(t *testing.T, url, ifMatch, body string, wantStatus int, wantETag string) {
	t.Helper()
	got, err := request(t.Context(), http.MethodPatch, url, header{"If-Match": ifMatch}, body)
	if err != nil {
		t.Fatalf("changing customer: %v", err)
	}
	if got.status != wantStatus || got.etag != wantETag {
		t.Fatalf("change %s: status, ETag = %d, %q, want %d, %q", body, got.status, got.etag, wantStatus, wantETag)
	}
}

// encodedEvent is an event as it is stored in the outbox or in Kafka.
type encodedEvent struct {
	topic, key, eventType, schemaName, schemaVersion, traceParent string
	value                                                         []byte
}

// fromRecord returns the event in a Kafka record.
func fromRecord(record *kgo.Record) encodedEvent {
	headers := map[string]string{}
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	return encodedEvent{
		topic:         record.Topic,
		key:           string(record.Key),
		eventType:     headers["event_type"],
		schemaName:    headers["schema_name"],
		schemaVersion: headers["schema_version"],
		traceParent:   headers["traceparent"],
		value:         record.Value,
	}
}

// committedEvents reads all events in the outbox. It uses its own connection, so
// it sees only what the service has committed.
func committedEvents(t *testing.T, databaseURL string) []encodedEvent {
	t.Helper()
	db, err := pgx.Connect(t.Context(), databaseURL)
	if err != nil {
		t.Fatalf("connecting to database: %v", err)
	}
	defer db.Close(context.Background())
	rows, err := db.Query(t.Context(),
		`SELECT topic, key, event_type, schema_name, schema_version, traceparent, value FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatalf("querying outbox: %v", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (encodedEvent, error) {
		var e encodedEvent
		err := row.Scan(&e.topic, &e.key, &e.eventType, &e.schemaName, &e.schemaVersion, &e.traceParent, &e.value)
		return e, err
	})
	if err != nil {
		t.Fatalf("reading outbox: %v", err)
	}
	return events
}

// checkEvent compares all parts of an event with what is expected for c, the
// state of the customer after the change. If wantOrigin has no correlation ID, the
// event is expected to start a new correlation. If it has no traceparent, the event is
// expected to have that of requests which do not state another.
func checkEvent(t *testing.T, got encodedEvent, wantType eventType, c customer, wantOrigin web.Origin) {
	t.Helper()
	if got.topic != "customers" || got.key != string(c.CustomerID) {
		t.Errorf("topic, key = %q, %q, want %q, %q", got.topic, got.key, "customers", c.CustomerID)
	}
	if got.eventType != string(wantType) || got.schemaName != "customers.v1.CustomerEvent" || got.schemaVersion != "1" {
		t.Errorf("event type, schema name, schema version = %q, %q, %q, want %q, %q, %q",
			got.eventType, got.schemaName, got.schemaVersion, wantType, "customers.v1.CustomerEvent", "1")
	}
	if wantOrigin.TraceParent == "" {
		wantOrigin.TraceParent = defaultTraceParent
	}
	if got.traceParent != string(wantOrigin.TraceParent) {
		t.Errorf("traceparent = %q, want %q", got.traceParent, wantOrigin.TraceParent)
	}

	var event customersv1.CustomerEvent
	if err := proto.Unmarshal(got.value, &event); err != nil {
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
		wantOrigin.CorrelationID = web.CorrelationID(newID)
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

// waitForBlockedUpdate waits until a transaction is blocked in an update of the
// customers table.
func waitForBlockedUpdate(t *testing.T, databaseURL string) {
	t.Helper()
	db, err := pgx.Connect(t.Context(), databaseURL)
	if err != nil {
		t.Fatalf("connecting to database: %v", err)
	}
	defer db.Close(context.Background())
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var blocked bool
		if err := db.QueryRow(t.Context(),
			`SELECT EXISTS (SELECT FROM pg_stat_activity
			 WHERE wait_event_type = 'Lock' AND query LIKE 'UPDATE customers%')`).Scan(&blocked); err != nil {
			t.Fatalf("querying activity: %v", err)
		}
		if blocked {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no update was blocked")
}

// consume reads the first count records of the customers topic.
func consume(t *testing.T, brokers string, count int) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers),
		kgo.ConsumeTopics(string(customersTopic)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("creating Kafka client: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var records []*kgo.Record
	for len(records) < count {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("consuming: got %d of %d records: %v", len(records), count, err)
		}
		records = append(records, fetches.Records()...)
	}
	if len(records) > count {
		t.Fatalf("got %d records, want %d", len(records), count)
	}
	return records
}

// startKafka starts Kafka in a container, creates the customers topic, and
// returns the broker's address.
func startKafka(t *testing.T) string {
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
	if _, err := kadm.NewClient(client).CreateTopic(t.Context(), 3, 1, nil, string(customersTopic)); err != nil {
		t.Fatalf("creating topic: %v", err)
	}
	return strings.Join(brokers, ",")
}

// startPostgres starts PostgreSQL in a container, creates the service's database
// from schema.sql, and returns the connection string of that database.
func startPostgres(t *testing.T) string {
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
	return "postgres://app:app@" + endpoint + "/" + name + "?sslmode=disable"
}

// startService runs the service in this process, waits until it accepts
// connections, and returns its base URL. When the test ends, it stops the
// service and checks that it shut down cleanly.
func startService(t *testing.T, databaseURL, brokers string) string {
	t.Helper()
	address := freeAddress(t)
	t.Setenv("DATABASE_URL", databaseURL)
	t.Setenv("KAFKA_BROKERS", brokers)
	t.Setenv("HTTP_ADDRESS", address)

	// t.Context() is cancelled before cleanup functions run. A separate context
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
