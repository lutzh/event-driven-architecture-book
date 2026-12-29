// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package main

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateCustomer(t *testing.T) {
	const domain = "@example.com"
	tests := []struct {
		name     string
		customer customer
		wantErr  error
	}{
		{name: "ordinary customer is valid", customer: customer{Name: "Ada", Email: "ada@example.com"}},
		{name: "longest name is valid, counted in characters", customer: customer{Name: strings.Repeat("é", maxNameLength), Email: "ada@example.com"}},
		{name: "longest email is valid", customer: customer{Name: "Ada", Email: strings.Repeat("a", maxEmailLength-len(domain)) + domain}},
		{name: "missing name is rejected", customer: customer{Email: "ada@example.com"}, wantErr: errBadRequest},
		{name: "blank name is rejected", customer: customer{Name: "  ", Email: "ada@example.com"}, wantErr: errBadRequest},
		{name: "name with a NUL character is rejected", customer: customer{Name: "A\x00da", Email: "ada@example.com"}, wantErr: errBadRequest},
		{name: "name that is too long is rejected", customer: customer{Name: strings.Repeat("a", maxNameLength+1), Email: "ada@example.com"}, wantErr: errBadRequest},
		{name: "invalid email is rejected", customer: customer{Name: "Ada", Email: "ada"}, wantErr: errBadRequest},
		{name: "email with a display name is rejected", customer: customer{Name: "Ada", Email: "Ada <ada@example.com>"}, wantErr: errBadRequest},
		{name: "email in angle brackets is rejected", customer: customer{Name: "Ada", Email: "<ada@example.com>"}, wantErr: errBadRequest},
		{name: "email that is too long is rejected", customer: customer{Name: "Ada", Email: strings.Repeat("a", maxEmailLength+1-len(domain)) + domain}, wantErr: errBadRequest},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := test.customer.validate(); !errors.Is(err, test.wantErr) {
				t.Errorf("error = %v, want %v", err, test.wantErr)
			}
		})
	}
}
