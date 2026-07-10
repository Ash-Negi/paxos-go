.PHONY: test test-full vet build docker

# Correctness tests (skips the slow scalability characterization runs).
test:
	go test -race -short ./...

# Everything, including the scalability tables (go test -v to see them).
test-full:
	go test -race -v ./...

vet:
	gofmt -l . && go vet ./...

build:
	go build -o bin/paxos-server ./cmd/paxos-server

docker:
	docker build -t paxos-server:latest .
