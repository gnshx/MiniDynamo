.PHONY: fmt vet test race cover build clean

fmt:
	test -z "$$(gofmt -l .)"

vet:
	go vet ./...

test:
	go test -v ./...

race:
	go test -race ./...

cover:
	go test -race -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

build:
	mkdir -p bin
	go build -o bin/minidynamo ./cmd/minidynamo
	go build -o bin/dynamocli ./cmd/dynamocli
	go build -o bin/benchmark ./cmd/benchmark

clean:
	rm -rf bin coverage.out data
