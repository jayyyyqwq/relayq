.PHONY: build test vet fmt bench db-up db-down docker

DB_URL ?= postgres://relayq:relayq@localhost:54330/relayq?sslmode=disable
export RELAYQ_TEST_DATABASE_URL ?= $(DB_URL)

build:
	go build -o bin/relayq ./cmd/relayq

test:
	go test -race -cover ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

bench:
	go test -run '^$$' -bench . -benchtime 2s -count 5 ./bench

db-up:
	docker compose up -d --wait postgres

db-down:
	docker compose down

docker:
	docker build -t relayq .
