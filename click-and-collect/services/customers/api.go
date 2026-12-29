// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/api"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/database"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/outbox"
)

// server holds the dependencies of the HTTP handlers.
type server struct {
	db *pgxpool.Pool
}

// registerHandlers returns a handler that dispatches the requests to the handlers of
// the service.
func (s *server) registerHandlers() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", api.Live)
	// Kafka is not checked, because requests do not depend on it. While Kafka is
	// down, events accumulate in the outbox.
	mux.HandleFunc("GET /readyz", api.Ready(s.db.Ping))
	mux.HandleFunc("POST /customers", s.register)
	mux.HandleFunc("GET /customers/{id}", s.get)
	mux.HandleFunc("PATCH /customers/{id}", s.changeContactDetails)
	return mux
}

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
func (s *server) saveRegistration(ctx context.Context, registered customer, origin api.Origin) error {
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
func (s *server) saveChange(ctx context.Context, changed customer, previous Version, origin api.Origin) error {
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if err := updateCustomer(ctx, tx, changed, previous); err != nil {
			return err
		}
		event := newCustomerEvent(contactDetailsChanged, changed, origin)
		return outbox.Store(ctx, tx, customersTopic, string(changed.CustomerID), event, origin.TraceParent)
	})
	if err != nil {
		return err
	}
	slog.InfoContext(ctx, "customer changed", "customer_id", changed.CustomerID, "version", changed.Version)
	return nil
}

// get returns a customer. It changes nothing, so there is no event.
func (s *server) get(w http.ResponseWriter, r *http.Request) {
	id, err := parseCustomerID(r.PathValue("id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	found, err := s.findCustomer(r.Context(), id)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeCustomer(w, http.StatusOK, found)
}

// registrationRequest is a request to register a customer.
type registrationRequest struct {
	customer customer
	origin   api.Origin
}

// parseRegistrationRequest checks the request. The customer it returns has a new ID
// and the first version.
func parseRegistrationRequest(r *http.Request) (registrationRequest, error) {
	origin, err := api.ParseOrigin(r)
	if err != nil {
		return registrationRequest{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	registered, err := api.Decode[customer](r)
	if err != nil {
		return registrationRequest{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	if err := registered.validate(); err != nil {
		return registrationRequest{}, err
	}
	registered.CustomerID = CustomerID(uuid.Must(uuid.NewV7()).String())
	registered.Version = 1
	return registrationRequest{customer: registered, origin: origin}, nil
}

// changeRequest is a request to change the contact details of a customer.
type changeRequest struct {
	customerID CustomerID
	// expectedVersion is the version on which the client has based the change.
	expectedVersion Version
	change          contactDetailsChange
	origin          api.Origin
}

// parseChangeRequest checks everything that can be checked without the customer.
func parseChangeRequest(r *http.Request) (changeRequest, error) {
	id, err := parseCustomerID(r.PathValue("id"))
	if err != nil {
		return changeRequest{}, err
	}
	expectedVersion, err := api.IfMatch(r)
	if errors.Is(err, api.ErrIfMatchMissing) {
		return changeRequest{}, err
	}
	if err != nil {
		return changeRequest{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	origin, err := api.ParseOrigin(r)
	if err != nil {
		return changeRequest{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	change, err := api.Decode[contactDetailsChange](r)
	if err != nil {
		return changeRequest{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	return changeRequest{
		customerID:      id,
		expectedVersion: Version(expectedVersion),
		change:          change,
		origin:          origin,
	}, nil
}

// parseCustomerID validates a customer ID received from outside.
func parseCustomerID(value string) (CustomerID, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return "", fmt.Errorf("%w: invalid customer ID", errBadRequest)
	}
	// uuid.Parse accepts several notations. String returns the canonical one, so a
	// customer's events always have the same key.
	return CustomerID(id.String()), nil
}

// applyTo returns the next version of the customer, with the change applied. If the
// change makes no difference, it returns current.
//
// It fails if current is not the version that the client has seen. Otherwise, the
// client would unknowingly overwrite the change of another.
func (request changeRequest) applyTo(current customer) (customer, error) {
	if current.Version != request.expectedVersion {
		return customer{}, errConcurrentModification
	}
	changed := request.change.apply(current)
	if changed == current {
		return current, nil
	}
	if err := changed.validate(); err != nil {
		return customer{}, err
	}
	changed.Version = current.Version + 1
	return changed, nil
}

// contactDetailsChange is the body of a PATCH request. Attributes that are nil
// were not sent and stay as they are.
type contactDetailsChange struct {
	Name  *string `json:"name"`
	Email *string `json:"email"`
}

// apply returns a new customer, which is current with the change applied.
func (change contactDetailsChange) apply(current customer) customer {
	changed := current
	if change.Name != nil {
		changed.Name = *change.Name
	}
	if change.Email != nil {
		changed.Email = *change.Email
	}
	return changed
}

// writeCustomer writes c as the response, with its version in the ETag header.
func writeCustomer(w http.ResponseWriter, status int, c customer) {
	w.Header().Set("ETag", api.ETag(int64(c.Version)))
	api.JSON(w, status, c)
}

// The reasons for which a request is rejected.
var (
	errBadRequest             = errors.New("bad request")
	errConcurrentModification = errors.New("customer has been modified in the meantime")
)

// writeError translates the reason why a request failed into a response.
func writeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, errBadRequest):
		api.Error(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, api.ErrIfMatchMissing):
		api.Error(w, http.StatusPreconditionRequired, err.Error())
	case errors.Is(err, pgx.ErrNoRows):
		api.Error(w, http.StatusNotFound, "customer not found")
	case errors.Is(err, errConcurrentModification):
		api.Error(w, http.StatusPreconditionFailed, err.Error())
	case database.IsUniqueViolation(err):
		api.Error(w, http.StatusConflict, "email is already registered")
	default:
		api.InternalError(w, r, err)
	}
}
