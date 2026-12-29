// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDecode(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
		Age  int    `json:"age"`
	}
	tests := []struct {
		name    string
		body    string
		want    payload
		wantErr bool
	}{
		{name: "valid body is decoded", body: `{"name":"Ada","age":36}`, want: payload{Name: "Ada", Age: 36}},
		{name: "malformed JSON is rejected", body: `{"name":`, wantErr: true},
		{name: "empty body is rejected", body: ``, wantErr: true},
		{name: "partially decoded value is not returned", body: `{"name":"Ada","age":"old"}`, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(test.body))
			got, err := Decode[payload](request)
			if (err != nil) != test.wantErr {
				t.Fatalf("error = %v, wantErr = %v", err, test.wantErr)
			}
			if got != test.want {
				t.Errorf("got %+v, want %+v", got, test.want)
			}
		})
	}
}
