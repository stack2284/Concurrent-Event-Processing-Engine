.PHONY: build test race vet bench suite clean

build:
	go build -o build/engine ./cmd/engine

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

bench: build
	./build/engine bench

suite: build
	./build/engine suite

clean:
	rm -rf build bin
