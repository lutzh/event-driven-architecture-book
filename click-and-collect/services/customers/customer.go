package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/mail"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/database"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/web"
)

// CustomerID identifies a customer. It is assigned by this service.
type CustomerID string

// Version counts the changes of a customer, starting at 1 for the registration.
//
// INVARIANT: every new version is stored in the same transaction as exactly one
// event, which has the version as its sequence number. Consumers can rely on
// sequence numbers without gaps.
//
// It also serves for optimistic locking: a change is stored only if the customer
// still has the version on which the change is based. Clients receive the version
// in the ETag header, and return it in the If-Match header of a change.
type Version int64

type customer struct {
	CustomerID CustomerID `json:"customer_id"`
	Name       string     `json:"name"`
	Email      string     `json:"email"`
	Version    Version    `json:"-"`
}

// The maximum lengths in characters. They also ensure that no event becomes too large
// for Kafka, which would block the relay.
const (
	maxNameLength = 200
	// maxEmailLength is the maximum length of an address that email can deliver to.
	maxEmailLength = 254
)

// validate checks the attributes that clients can set.
func (c customer) validate() error {
	if strings.TrimSpace(c.Name) == "" {
		return fmt.Errorf("%w: name is required", errBadRequest)
	}
	// Among the control characters is NUL, which PostgreSQL cannot store in a text.
	if strings.ContainsFunc(c.Name, unicode.IsControl) {
		return fmt.Errorf("%w: name contains control characters", errBadRequest)
	}
	if utf8.RuneCountInString(c.Name) > maxNameLength {
		return fmt.Errorf("%w: name is longer than %d characters", errBadRequest, maxNameLength)
	}
	// ParseAddress also accepts an address with a display name, such as
	// "Ada <ada@example.com>". The same address could then be registered twice.
	address, err := mail.ParseAddress(c.Email)
	if err != nil || address.Address != c.Email {
		return fmt.Errorf("%w: invalid email", errBadRequest)
	}
	if utf8.RuneCountInString(c.Email) > maxEmailLength {
		return fmt.Errorf("%w: email is longer than %d characters", errBadRequest, maxEmailLength)
	}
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
	origin   web.Origin
}

// parseRegistrationRequest checks the request. The customer it returns has a new ID
// and the first version.
func parseRegistrationRequest(r *http.Request) (registrationRequest, error) {
	origin, err := web.ParseOrigin(r)
	if err != nil {
		return registrationRequest{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	registered, err := web.Decode[customer](r)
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
	origin          web.Origin
}

// parseChangeRequest checks everything that can be checked without the customer.
func parseChangeRequest(r *http.Request) (changeRequest, error) {
	id, err := parseCustomerID(r.PathValue("id"))
	if err != nil {
		return changeRequest{}, err
	}
	expectedVersion, err := web.IfMatch(r)
	if errors.Is(err, web.ErrIfMatchMissing) {
		return changeRequest{}, err
	}
	if err != nil {
		return changeRequest{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	origin, err := web.ParseOrigin(r)
	if err != nil {
		return changeRequest{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	change, err := web.Decode[contactDetailsChange](r)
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

// findCustomer reads a customer. It returns pgx.ErrNoRows if there is none with id.
func (s *server) findCustomer(ctx context.Context, id CustomerID) (customer, error) {
	c := customer{CustomerID: id}
	err := s.db.QueryRow(ctx,
		`SELECT name, email, version FROM customers WHERE customer_id = $1`, id).
		Scan(&c.Name, &c.Email, &c.Version)
	if err != nil {
		return customer{}, fmt.Errorf("reading customer: %w", err)
	}
	return c, nil
}

// insertCustomer saves a new customer.
//
// The unique constraint on email guarantees that an address is registered only once,
// even when requests arrive concurrently.
func insertCustomer(ctx context.Context, tx pgx.Tx, registered customer) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO customers (customer_id, name, email, version) VALUES ($1, $2, $3, $4)`,
		registered.CustomerID, registered.Name, registered.Email, registered.Version)
	if err != nil {
		return fmt.Errorf("inserting customer: %w", err)
	}
	return nil
}

// updateCustomer saves the changed customer by means of optimistic locking: the
// update takes effect only if the stored customer still has the previous version. Of
// several concurrent changes, only one can thus create the next version.
//
// NB: comparing the versions after reading the customer does not suffice. Between
// that and this update, another request could still change the customer.
//
// If no row is updated, the version must have changed: applyChange has already
// established that the customer exists.
func updateCustomer(ctx context.Context, tx pgx.Tx, changed customer, previous Version) error {
	result, err := tx.Exec(ctx,
		`UPDATE customers SET name = $1, email = $2, version = $3 WHERE customer_id = $4 AND version = $5`,
		changed.Name, changed.Email, changed.Version, changed.CustomerID, previous)
	if err != nil {
		return fmt.Errorf("updating customer: %w", err)
	}
	if result.RowsAffected() == 0 {
		return errConcurrentModification
	}
	return nil
}

// writeCustomer writes c as the response, with its version in the ETag header.
func writeCustomer(w http.ResponseWriter, status int, c customer) {
	w.Header().Set("ETag", web.ETag(int64(c.Version)))
	web.JSON(w, status, c)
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
		web.Error(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, web.ErrIfMatchMissing):
		web.Error(w, http.StatusPreconditionRequired, err.Error())
	case errors.Is(err, pgx.ErrNoRows):
		web.Error(w, http.StatusNotFound, "customer not found")
	case errors.Is(err, errConcurrentModification):
		web.Error(w, http.StatusPreconditionFailed, err.Error())
	case database.IsUniqueViolation(err):
		web.Error(w, http.StatusConflict, "email is already registered")
	default:
		web.InternalError(w, r, err)
	}
}
