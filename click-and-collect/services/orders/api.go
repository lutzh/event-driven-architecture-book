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
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/api"
	"github.com/lutzh/event-driven-architecture-book/click-and-collect/internal/outbox"
)

// server holds the dependencies of the HTTP handlers.
type server struct {
	db    *pgxpool.Pool
	slots slotRules
}

// registerHandlers returns a handler that dispatches the requests to the handlers of
// the service.
func (s *server) registerHandlers() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", api.Live)
	// Kafka is not checked, because requests do not depend on it. While Kafka is
	// down, events accumulate in the outbox.
	mux.HandleFunc("GET /readyz", api.Ready(s.db.Ping))
	mux.HandleFunc("POST /orders", s.placeOrder)
	mux.HandleFunc("GET /orders/{id}", s.getOrder)
	mux.HandleFunc("POST /orders/{id}/reschedule", s.rescheduleOrder)
	mux.HandleFunc("POST /orders/{id}/cancel", s.cancelOrder)
	mux.HandleFunc("GET /products", s.listProducts)
	return mux
}

// placeOrder places a new order.
func (s *server) placeOrder(w http.ResponseWriter, r *http.Request) {
	request, err := parsePlacementRequest(r, s.slots)
	if err != nil {
		writeError(w, r, err)
		return
	}
	placed, err := s.applyPlacement(r.Context(), request)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOrder(w, http.StatusCreated, placed)
}

// applyPlacement creates the requested order at the current prices, and saves it.
//
// NB: whether the customer exists is not checked, as this service knows only the ID.
// Asking the customers service would make every order depend on its availability.
func (s *server) applyPlacement(ctx context.Context, request placementRequest) (order, error) {
	products, err := s.findProducts(ctx, request.productIDs())
	if err != nil {
		return order{}, err
	}
	lines, err := request.orderLines(products)
	if err != nil {
		return order{}, err
	}
	placed := newOrder(request.customerID, request.slot, lines)
	if err := s.savePlacement(ctx, placed, request.origin); err != nil {
		return order{}, err
	}
	return placed, nil
}

// savePlacement saves the new order and the event about its placement. They are
// committed together, or not at all.
func (s *server) savePlacement(ctx context.Context, placed order, origin api.Origin) error {
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if err := insertOrder(ctx, tx, placed); err != nil {
			return err
		}
		event := newOrderEvent(orderPlaced, placed, origin)
		return outbox.Store(ctx, tx, ordersTopic, string(placed.OrderID), event, origin.TraceParent)
	})
	if err != nil {
		return err
	}
	slog.InfoContext(ctx, "order placed", "order_id", placed.OrderID)
	return nil
}

// rescheduleOrder moves an order to a different pickup slot, provided that it still
// has the version that the client has seen.
func (s *server) rescheduleOrder(w http.ResponseWriter, r *http.Request) {
	request, err := parseReschedulingRequest(r, s.slots)
	if err != nil {
		writeError(w, r, err)
		return
	}
	rescheduled, err := s.applyRescheduling(r.Context(), request)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOrder(w, http.StatusOK, rescheduled)
}

// applyRescheduling moves the order to the requested slot and saves the result. It
// returns the order after the change.
func (s *server) applyRescheduling(ctx context.Context, request reschedulingRequest) (order, error) {
	current, err := s.findExpectedOrder(ctx, request.orderID, request.expectedVersion)
	if err != nil {
		return order{}, err
	}
	rescheduled, err := current.reschedule(request.slot)
	if err != nil {
		return order{}, err
	}
	if rescheduled.Version == current.Version {
		// Nothing happened, so there is no new version and no event.
		return current, nil
	}
	if err := s.saveChange(ctx, orderRescheduled, rescheduled, current.Version, request.origin); err != nil {
		return order{}, err
	}
	return rescheduled, nil
}

// cancelOrder cancels an order, provided that it still has the version that the client
// has seen.
func (s *server) cancelOrder(w http.ResponseWriter, r *http.Request) {
	request, err := parseChangeRequest(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	canceled, err := s.applyCancellation(r.Context(), request)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOrder(w, http.StatusOK, canceled)
}

// applyCancellation cancels the order and saves the result. It returns the order after
// the change.
func (s *server) applyCancellation(ctx context.Context, request changeRequest) (order, error) {
	current, err := s.findExpectedOrder(ctx, request.orderID, request.expectedVersion)
	if err != nil {
		return order{}, err
	}
	canceled := current.cancel()
	if canceled.Version == current.Version {
		// Nothing happened, so there is no new version and no event.
		return current, nil
	}
	if err := s.saveChange(ctx, orderCanceled, canceled, current.Version, request.origin); err != nil {
		return order{}, err
	}
	return canceled, nil
}

// findExpectedOrder reads the order that a client wants to change. It fails if the
// order does not have the version that the client has seen. Otherwise, the client
// would unknowingly overwrite the change of another.
func (s *server) findExpectedOrder(ctx context.Context, id OrderID, expected Version) (order, error) {
	current, err := s.findOrder(ctx, id)
	if err != nil {
		return order{}, err
	}
	if current.Version != expected {
		return order{}, errConcurrentModification
	}
	return current, nil
}

// saveChange saves the changed order and the event about the change. They are
// committed together, or not at all.
func (s *server) saveChange(ctx context.Context, eventType eventType, changed order, previous Version, origin api.Origin) error {
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if err := updateOrder(ctx, tx, changed, previous); err != nil {
			return err
		}
		event := newOrderEvent(eventType, changed, origin)
		return outbox.Store(ctx, tx, ordersTopic, string(changed.OrderID), event, origin.TraceParent)
	})
	if err != nil {
		return err
	}
	slog.InfoContext(ctx, "order changed", "order_id", changed.OrderID, "version", changed.Version, "event_type", eventType)
	return nil
}

// getOrder returns an order. It changes nothing, so there is no event.
func (s *server) getOrder(w http.ResponseWriter, r *http.Request) {
	id, err := parseOrderID(r.PathValue("id"))
	if err != nil {
		writeError(w, r, err)
		return
	}
	found, err := s.findOrder(r.Context(), id)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeOrder(w, http.StatusOK, found)
}

// listProducts returns all products that can be ordered.
func (s *server) listProducts(w http.ResponseWriter, r *http.Request) {
	products, err := s.allProducts(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeProducts(w, products)
}

// orderRequest is the body of a request to place an order.
type orderRequest struct {
	CustomerID string        `json:"customer_id"`
	Lines      []lineRequest `json:"lines"`
	// Optional: the start of the pickup slot. Default: the earliest slot.
	SlotStart *time.Time `json:"slot_start"`
}

type lineRequest struct {
	ProductID string `json:"product_id"`
	// Pieces, or grams for weighed goods.
	Quantity int32 `json:"quantity"`
}

// placementRequest is a request to place an order, after it has been checked.
type placementRequest struct {
	customerID CustomerID
	slot       pickupSlot
	lines      []requestedLine
	origin     api.Origin
}

type requestedLine struct {
	productID ProductID
	quantity  Quantity
}

// parsePlacementRequest checks everything that can be checked without the products.
func parsePlacementRequest(r *http.Request, slots slotRules) (placementRequest, error) {
	origin, err := api.ParseOrigin(r)
	if err != nil {
		return placementRequest{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	body, err := api.Decode[orderRequest](r)
	if err != nil {
		return placementRequest{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	customerID, err := parseCustomerID(body.CustomerID)
	if err != nil {
		return placementRequest{}, err
	}
	lines, err := parseLines(body.Lines)
	if err != nil {
		return placementRequest{}, err
	}
	now := time.Now()
	slot := slots.earliestSlot(now)
	if body.SlotStart != nil {
		if slot, err = slots.slotAt(*body.SlotStart, now); err != nil {
			return placementRequest{}, err
		}
	}
	return placementRequest{customerID: customerID, slot: slot, lines: lines, origin: origin}, nil
}

// maxLines is the maximum number of lines in an order. It also ensures that no event
// becomes too large for Kafka, which would block the relay.
const maxLines = 100

// parseLines checks the lines of an order. Each product may appear only once.
func parseLines(received []lineRequest) ([]requestedLine, error) {
	if len(received) == 0 {
		return nil, fmt.Errorf("%w: at least one line is required", errBadRequest)
	}
	if len(received) > maxLines {
		return nil, fmt.Errorf("%w: more than %d lines", errBadRequest, maxLines)
	}
	lines := make([]requestedLine, len(received))
	seen := make(map[ProductID]bool, len(received))
	for i, line := range received {
		productID, err := parseProductID(line.ProductID)
		if err != nil {
			return nil, err
		}
		if seen[productID] {
			return nil, fmt.Errorf("%w: product %s appears more than once", errBadRequest, productID)
		}
		if line.Quantity < 1 {
			return nil, fmt.Errorf("%w: quantity must be positive", errBadRequest)
		}
		seen[productID] = true
		lines[i] = requestedLine{productID: productID, quantity: Quantity(line.Quantity)}
	}
	return lines, nil
}

// productIDs returns the IDs of the requested products.
func (request placementRequest) productIDs() []ProductID {
	ids := make([]ProductID, len(request.lines))
	for i, line := range request.lines {
		ids[i] = line.productID
	}
	return ids
}

// orderLines returns the requested lines along with their products. It fails if one of
// them is not among the products.
func (request placementRequest) orderLines(products map[ProductID]product) ([]orderLine, error) {
	lines := make([]orderLine, len(request.lines))
	for i, line := range request.lines {
		p, ok := products[line.productID]
		if !ok {
			return nil, fmt.Errorf("%w: unknown product %s", errBadRequest, line.productID)
		}
		lines[i] = orderLine{Product: p, Quantity: line.quantity}
	}
	return lines, nil
}

// changeRequest contains what all requests to change an order have in common. A
// cancellation needs nothing else.
type changeRequest struct {
	orderID OrderID
	// expectedVersion is the version on which the client has based the change.
	expectedVersion Version
	origin          api.Origin
}

// parseChangeRequest checks everything that can be checked without the order.
func parseChangeRequest(r *http.Request) (changeRequest, error) {
	id, err := parseOrderID(r.PathValue("id"))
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
	return changeRequest{orderID: id, expectedVersion: Version(expectedVersion), origin: origin}, nil
}

// rescheduleRequest is the body of a request to reschedule an order.
type rescheduleRequest struct {
	// The start of the new pickup slot.
	SlotStart *time.Time `json:"slot_start"`
}

// reschedulingRequest is a request to reschedule an order, after it has been checked.
type reschedulingRequest struct {
	changeRequest
	slot pickupSlot
}

// parseReschedulingRequest checks everything that can be checked without the order.
func parseReschedulingRequest(r *http.Request, slots slotRules) (reschedulingRequest, error) {
	change, err := parseChangeRequest(r)
	if err != nil {
		return reschedulingRequest{}, err
	}
	body, err := api.Decode[rescheduleRequest](r)
	if err != nil {
		return reschedulingRequest{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	if body.SlotStart == nil {
		return reschedulingRequest{}, fmt.Errorf("%w: slot_start is required", errBadRequest)
	}
	slot, err := slots.slotAt(*body.SlotStart, time.Now())
	if err != nil {
		return reschedulingRequest{}, err
	}
	return reschedulingRequest{changeRequest: change, slot: slot}, nil
}

// parseOrderID validates an order ID received from outside.
func parseOrderID(value string) (OrderID, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return "", fmt.Errorf("%w: invalid order ID", errBadRequest)
	}
	// uuid.Parse accepts several notations. String returns the canonical one, so an
	// order's events always have the same key.
	return OrderID(id.String()), nil
}

// parseCustomerID validates a customer ID received from outside. It returns the
// canonical notation, which the customers service uses as well.
func parseCustomerID(value string) (CustomerID, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return "", fmt.Errorf("%w: invalid customer ID", errBadRequest)
	}
	return CustomerID(id.String()), nil
}

// parseProductID validates a product ID received from outside. It returns the canonical
// notation, so that equal IDs are recognized as such.
func parseProductID(value string) (ProductID, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return "", fmt.Errorf("%w: invalid product ID", errBadRequest)
	}
	return ProductID(id.String()), nil
}

type orderResponse struct {
	OrderID             string             `json:"order_id"`
	CustomerID          string             `json:"customer_id"`
	Status              string             `json:"status"`
	SlotStart           time.Time          `json:"slot_start"`
	SlotEnd             time.Time          `json:"slot_end"`
	EstimatedTotalCents int64              `json:"estimated_total_cents"`
	Lines               []*orderedLineJSON `json:"lines"`
}

type orderedLineJSON struct {
	ProductID   string `json:"product_id"`
	ProductName string `json:"product_name"`
	// Pieces, or grams for weighed goods.
	Quantity int32 `json:"quantity"`
	// The price of a piece, or of a kilogram for weighed goods.
	UnitPriceCents int64 `json:"unit_price_cents"`
	Weighed        bool  `json:"weighed"`
}

// writeOrder writes o as the response, with its version in the ETag header.
func writeOrder(w http.ResponseWriter, status int, o order) {
	w.Header().Set("ETag", api.ETag(int64(o.Version)))
	api.JSON(w, status, newOrderResponse(o))
}

func newOrderResponse(o order) orderResponse {
	lines := make([]*orderedLineJSON, len(o.Lines))
	for i, line := range o.Lines {
		lines[i] = &orderedLineJSON{
			ProductID:      string(line.Product.ProductID),
			ProductName:    line.Product.Name,
			Quantity:       int32(line.Quantity),
			UnitPriceCents: int64(line.Product.UnitPrice),
			Weighed:        line.Product.Weighed,
		}
	}
	return orderResponse{
		OrderID:             string(o.OrderID),
		CustomerID:          string(o.CustomerID),
		Status:              string(o.Status),
		SlotStart:           o.Slot.start,
		SlotEnd:             o.Slot.end,
		EstimatedTotalCents: int64(o.estimatedTotal()),
		Lines:               lines,
	}
}

type productResponse struct {
	ProductID string `json:"product_id"`
	Name      string `json:"name"`
	// The price of a piece, or of a kilogram for weighed goods.
	UnitPriceCents int64 `json:"unit_price_cents"`
	Weighed        bool  `json:"weighed"`
}

// writeProducts writes the products as the response.
func writeProducts(w http.ResponseWriter, products []product) {
	response := make([]productResponse, len(products))
	for i, p := range products {
		response[i] = productResponse{
			ProductID:      string(p.ProductID),
			Name:           p.Name,
			UnitPriceCents: int64(p.UnitPrice),
			Weighed:        p.Weighed,
		}
	}
	api.JSON(w, http.StatusOK, response)
}

// The reasons for which a request is rejected.
var (
	errBadRequest             = errors.New("bad request")
	errConcurrentModification = errors.New("order has been modified in the meantime")
	errOrderCanceled          = errors.New("order has been canceled")
)

// writeError translates the reason why a request failed into a response.
func writeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, errBadRequest):
		api.Error(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, api.ErrIfMatchMissing):
		api.Error(w, http.StatusPreconditionRequired, err.Error())
	case errors.Is(err, pgx.ErrNoRows):
		api.Error(w, http.StatusNotFound, "order not found")
	case errors.Is(err, errConcurrentModification):
		api.Error(w, http.StatusPreconditionFailed, err.Error())
	case errors.Is(err, errOrderCanceled):
		api.Error(w, http.StatusConflict, err.Error())
	default:
		api.InternalError(w, r, err)
	}
}
