package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestParseOriginUsesHeaders(t *testing.T) {
	const traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	tests := []struct {
		name          string
		correlationID string
		requestID     string
		wantErr       bool
	}{
		{name: "both headers are used", correlationID: "checkout-42", requestID: "request-7"},
		{name: "missing request ID leaves the causation empty", correlationID: "checkout-42"},
		{name: "longest permitted ID is used", correlationID: strings.Repeat("x", maxIDLength)},
		{name: "correlation ID that is too long is rejected", correlationID: strings.Repeat("x", maxIDLength+1), wantErr: true},
		{name: "request ID that is too long is rejected", requestID: strings.Repeat("x", maxIDLength+1), wantErr: true},
		{name: "correlation ID that is not ASCII is rejected", correlationID: "\xff", wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, "/", nil)
			request.Header.Set("X-Correlation-Id", test.correlationID)
			request.Header.Set("X-Request-Id", test.requestID)
			request.Header.Set("traceparent", traceParent)
			got, err := ParseOrigin(request)
			if (err != nil) != test.wantErr {
				t.Fatalf("error = %v, wantErr = %v", err, test.wantErr)
			}
			if test.wantErr {
				return
			}
			want := Origin{CorrelationID: CorrelationID(test.correlationID), CausationID: CausationID(test.requestID), TraceParent: traceParent}
			if got != want {
				t.Errorf("origin = %+v, want %+v", got, want)
			}
		})
	}
}

func TestParseOriginStartsNewCorrelationAndTrace(t *testing.T) {
	first, err := ParseOrigin(httptest.NewRequest(http.MethodPost, "/", nil))
	if err != nil {
		t.Fatalf("parsing first request: %v", err)
	}
	second, err := ParseOrigin(httptest.NewRequest(http.MethodPost, "/", nil))
	if err != nil {
		t.Fatalf("parsing second request: %v", err)
	}
	if _, err := uuid.Parse(string(first.CorrelationID)); err != nil {
		t.Errorf("correlation ID = %q, want a UUID", first.CorrelationID)
	}
	if first.CorrelationID == second.CorrelationID {
		t.Errorf("both requests have the correlation ID %q, want different ones", first.CorrelationID)
	}
	if first.TraceParent == "" || first.TraceParent == second.TraceParent {
		t.Errorf("traceparents = %q, %q, want two different ones", first.TraceParent, second.TraceParent)
	}
	if first.CausationID != "" {
		t.Errorf("causation ID = %q, want none", first.CausationID)
	}
}
