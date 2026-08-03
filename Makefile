.PHONY: test test-race vet fmt build

test:
	go test ./...

test-race:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -w cmd internal

build:
	go build -trimpath -o bin/auction-service ./cmd/auction-service
