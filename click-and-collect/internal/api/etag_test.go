// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestIfMatch(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    int64
		wantErr error
	}{
		{name: "ETag of the first version", value: ETag(1), want: 1},
		{name: "ETag of a later version", value: ETag(42), want: 42},
		{name: "missing header is rejected", value: "", wantErr: ErrIfMatchMissing},
		{name: "unquoted version is rejected", value: `1`, wantErr: errIfMatchInvalid},
		{name: "weak ETag is rejected", value: `W/"1"`, wantErr: errIfMatchInvalid},
		{name: "wildcard is rejected", value: `*`, wantErr: errIfMatchInvalid},
		{name: "list is rejected", value: `"1", "2"`, wantErr: errIfMatchInvalid},
		{name: "text is rejected", value: `"one"`, wantErr: errIfMatchInvalid},
		{name: "zero is rejected", value: `"0"`, wantErr: errIfMatchInvalid},
		{name: "other notation of a version is rejected", value: `"+1"`, wantErr: errIfMatchInvalid},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPatch, "/", nil)
			if test.value != "" {
				request.Header.Set("If-Match", test.value)
			}
			got, err := IfMatch(request)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("error = %v, want %v", err, test.wantErr)
			}
			if got != test.want {
				t.Errorf("version = %d, want %d", got, test.want)
			}
		})
	}
}
