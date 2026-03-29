.PHONY: build test test-race lint proto migrate-up migrate-down docker-up docker-down bench load-test check

build:
	go build ./...

test:
	go test ./...

test-race:
	go test -race ./...

lint:
	golangci-lint run

vet:
	go vet ./...

check: build vet test-race lint

proto:
	buf generate

bench:
	go test -bench=. -benchmem ./...

clean:
	rm -rf bin/
