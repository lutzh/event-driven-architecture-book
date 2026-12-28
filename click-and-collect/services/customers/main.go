// Command customers registers customers and maintains their contact details.
//
// It publishes an event about every change to the "customers" topic. This file
// shows how the events come about. The parts of the service that have no bearing
// on events are in customer.go.
package main

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/config"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/database"
	commonv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/common/v1"
	customersv1 "github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/events/customers/v1"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/outbox"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/service"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/web"
)

const name = "customers"

// server holds the dependencies of the HTTP handlers.
type server struct {
	db *pgxpool.Pool
}

func main() { service.Run(run) }

func run(ctx context.Context) error {
	db, err := database.Open(ctx, config.DatabaseURL(name))
	if err != nil {
		return err
	}
	// Runs after g.Wait returns, when the HTTP server and the relay have stopped,
	// so work still in flight at shutdown can use the database.
	defer db.Close()

	g, ctx := errgroup.WithContext(ctx)

	// Publishes the events that the handlers store in the outbox. Events stored
	// after the relay has stopped stay in the database until the next start.
	g.Go(func() error { return outbox.RunRelay(ctx, db, config.KafkaBrokers()) })

	s := &server{db: db}
	handler := s.registerHandlers()
	g.Go(func() error { return web.Serve(ctx, config.String("HTTP_ADDRESS", ":8082"), handler) })

	return g.Wait()
}

// registerHandlers returns a handler that dispatches the requests to the handlers of
// the service.
func (s *server) registerHandlers() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", web.Live)
	// Kafka is not checked, because requests do not depend on it. While Kafka is
	// down, events accumulate in the outbox.
	mux.HandleFunc("GET /readyz", web.Ready(s.db.Ping))
	mux.HandleFunc("POST /customers", s.register)
	mux.HandleFunc("GET /customers/{id}", s.get)
	mux.HandleFunc("PATCH /customers/{id}", s.changeContactDetails)
	return mux
}

// customersTopic is the Kafka topic for all events about customers.
const customersTopic outbox.Topic = "customers"

// customerSchemaVersion is the version of the CustomerEvent Protobuf schema.
const customerSchemaVersion = "1"

// eventType says what happened to a customer. All types share one schema.
type eventType string

const (
	customerRegistered            eventType = "CustomerRegistered"
	customerContactDetailsChanged eventType = "CustomerContactDetailsChanged"
)

// register registers a new customer.
func (s *server) register(w http.ResponseWriter, r *http.Request) {
	request, err := parseRegistrationRequest(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if err := s.saveRegistration(r.Context(), request.customer, request.origin); err != nil {
		writeError(w, r, err)
		return
	}
	writeCustomer(w, http.StatusCreated, request.customer)
}

// saveRegistration saves the new customer and the event about the registration.
// They are committed together, or not at all.
func (s *server) saveRegistration(ctx context.Context, registered customer, origin web.Origin) error {
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if err := insertCustomer(ctx, tx, registered); err != nil {
			return err
		}
		event := newCustomerEvent(customerRegistered, registered, origin)
		return outbox.Store(ctx, tx, customersTopic, string(registered.CustomerID), event, origin.TraceParent)
	})
	if err != nil {
		return err
	}
	slog.InfoContext(ctx, "customer registered", "customer_id", registered.CustomerID)
	return nil
}

// changeContactDetails changes a customer, provided that it still has the version
// that the client has seen.
func (s *server) changeContactDetails(w http.ResponseWriter, r *http.Request) {
	request, err := parseChangeRequest(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	changed, err := s.applyChange(r.Context(), request)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeCustomer(w, http.StatusOK, changed)
}

// applyChange applies the requested change to the customer and saves the result. It
// returns the customer after the change.
func (s *server) applyChange(ctx context.Context, request changeRequest) (customer, error) {
	current, err := s.findCustomer(ctx, request.customerID)
	if err != nil {
		return customer{}, err
	}
	changed, err := request.applyTo(current)
	if err != nil {
		return customer{}, err
	}
	if changed == current {
		// Nothing happened, so there is no new version and no event.
		return current, nil
	}
	if err := s.saveChange(ctx, changed, current.Version, request.origin); err != nil {
		return customer{}, err
	}
	return changed, nil
}

// saveChange saves the changed customer and the event about the change. They are
// committed together, or not at all.
func (s *server) saveChange(ctx context.Context, changed customer, previous Version, origin web.Origin) error {
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if err := updateCustomer(ctx, tx, changed, previous); err != nil {
			return err
		}
		event := newCustomerEvent(customerContactDetailsChanged, changed, origin)
		return outbox.Store(ctx, tx, customersTopic, string(changed.CustomerID), event, origin.TraceParent)
	})
	if err != nil {
		return err
	}
	slog.InfoContext(ctx, "customer changed", "customer_id", changed.CustomerID, "version", changed.Version)
	return nil
}

// newCustomerEvent describes what happened to c, with c being the state after the
// change.
func newCustomerEvent(eventType eventType, c customer, origin web.Origin) *customersv1.CustomerEvent {
	return &customersv1.CustomerEvent{
		Metadata: &commonv1.EventMetadata{
			EventId:       uuid.Must(uuid.NewV7()).String(),
			EventType:     string(eventType),
			Version:       customerSchemaVersion,
			SequenceNo:    int64(c.Version),
			Timestamp:     timestamppb.Now(),
			CorrelationId: string(origin.CorrelationID),
			CausationId:   string(origin.CausationID),
			Source:        name,
		},
		CustomerId: string(c.CustomerID),
		Name:       c.Name,
		Email:      c.Email,
	}
}
