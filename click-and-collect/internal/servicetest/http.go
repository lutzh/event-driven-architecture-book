// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

//go:build integration

package servicetest

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

var httpClient = &http.Client{Timeout: 10 * time.Second}

// Response is the part of an HTTP response that the tests examine.
type Response struct {
	Status int
	ETag   string
	Body   []byte
}

// Header contains the headers of a request. Those that are empty are not sent.
type Header map[string]string

// DefaultTraceParent is the traceparent of all requests that do not state another.
const DefaultTraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// Request sends a request, always with a traceparent. It may be called from any
// goroutine, as it leaves it to the caller to fail the test.
func Request(ctx context.Context, method, url string, header Header, body string) (Response, error) {
	request, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
	if err != nil {
		return Response{}, fmt.Errorf("creating request: %w", err)
	}
	request.Header.Set("traceparent", DefaultTraceParent)
	for key, value := range header {
		if value != "" {
			request.Header.Set(key, value)
		}
	}
	received, err := httpClient.Do(request)
	if err != nil {
		return Response{}, err
	}
	defer received.Body.Close()
	receivedBody, err := io.ReadAll(received.Body)
	if err != nil {
		return Response{}, fmt.Errorf("reading response: %w", err)
	}
	return Response{Status: received.StatusCode, ETag: received.Header.Get("ETag"), Body: receivedBody}, nil
}
