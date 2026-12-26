.PHONY: test race bench vet build run

vet:
	go vet ./...

test:
	go test -v ./...

race:
	go test -v -race -count=3 ./...

bench:
	go test -bench=. -benchmem ./pkg/dispatcher

build:
	go build -o bin/dispatcher ./cmd/dispatcher

run:
	go run ./cmd/dispatcher -addr :8080
