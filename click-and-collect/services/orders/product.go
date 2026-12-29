// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ProductID identifies a product.
type ProductID string

// MoneyCents is an amount of money in cents.
type MoneyCents int64

type product struct {
	ProductID ProductID
	Name      string
	// UnitPrice is the price of a piece, or of a kilogram for weighed goods.
	UnitPrice MoneyCents
	Weighed   bool
}

// allProducts reads the whole range of products.
func (s *server) allProducts(ctx context.Context) ([]product, error) {
	rows, err := s.db.Query(ctx,
		`SELECT product_id, name, unit_price_cents, weighed FROM products ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("querying products: %w", err)
	}
	products, err := pgx.CollectRows(rows, scanProduct)
	if err != nil {
		return nil, fmt.Errorf("reading products: %w", err)
	}
	return products, nil
}

// findProducts reads the products with the given IDs. Those that do not exist are
// missing in the result.
func (s *server) findProducts(ctx context.Context, ids []ProductID) (map[ProductID]product, error) {
	rows, err := s.db.Query(ctx,
		`SELECT product_id, name, unit_price_cents, weighed FROM products WHERE product_id = ANY($1)`, ids)
	if err != nil {
		return nil, fmt.Errorf("querying products: %w", err)
	}
	found, err := pgx.CollectRows(rows, scanProduct)
	if err != nil {
		return nil, fmt.Errorf("reading products: %w", err)
	}
	products := make(map[ProductID]product, len(found))
	for _, p := range found {
		products[p.ProductID] = p
	}
	return products, nil
}

func scanProduct(row pgx.CollectableRow) (product, error) {
	var p product
	err := row.Scan(&p.ProductID, &p.Name, &p.UnitPrice, &p.Weighed)
	return p, err
}
