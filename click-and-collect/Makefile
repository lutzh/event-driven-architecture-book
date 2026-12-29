# This code is meant to illustrate concepts from the book "Event-Driven Architecture". It
# may be lacking in other aspects that are not relevant to that goal.
#
# Copyright (c) 2026 Lutz Huehnken
# SPDX-License-Identifier: MIT

## generate: generate the Go code for the events from the Protobuf schemas (needs buf).
## The result is committed, so that the code can be read and compiled without buf.
.PHONY: generate
generate:
	buf generate

## build: compile all
.PHONY: build
build: generate
	go build -o bin/ ./services/... 

## test
.PHONY: test
test:
	go test ./...

## integration-test: run the integration tests, one service at a time (needs Docker)
.PHONY: integration-test
integration-test:
	go test -tags integration -count=1 -p 1 ./services/...

## fmt: format all Go code
.PHONY: fmt
fmt:
	gofmt -w .

## hooks: enable the repository's Git hooks (once per clone)
.PHONY: hooks
hooks:
	git config core.hooksPath .githooks

## vet: report suspicious code, including in the integration tests
.PHONY: vet
vet:
	go vet -tags integration ./...
