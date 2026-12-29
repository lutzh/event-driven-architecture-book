// This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
// may be lacking in other aspects that are not relevant to that goal.
//
// Copyright (c) 2026 Lutz Huehnken
// SPDX-License-Identifier: MIT

package api

import (
	"errors"
	"net/http"
	"strconv"
)

// ErrIfMatchMissing means that a request has no If-Match header. The status to
// report it with is 428 (Precondition Required).
var ErrIfMatchMissing = errors.New("If-Match header is required")

var errIfMatchInvalid = errors.New("invalid If-Match header: must be an ETag as received")

// ETag returns the version of an entity as the value of an ETag header, which is
// quoted. Clients return it in the If-Match header of a change, to state the version
// on which the change is based.
func ETag(version int64) string {
	return strconv.Quote(strconv.FormatInt(version, 10))
}

// IfMatch returns the version in the If-Match header of a request, or
// ErrIfMatchMissing if there is none. It accepts only what ETag returns for a
// positive version. HTTP also permits lists and the wildcard *, but a change is
// based on exactly one version.
func IfMatch(r *http.Request) (int64, error) {
	value := r.Header.Get("If-Match")
	if value == "" {
		return 0, ErrIfMatchMissing
	}
	unquoted, err := strconv.Unquote(value)
	if err != nil {
		return 0, errIfMatchInvalid
	}
	version, err := strconv.ParseInt(unquoted, 10, 64)
	if err != nil || version < 1 || ETag(version) != value {
		return 0, errIfMatchInvalid
	}
	return version, nil
}
