VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
BINARY  := bin/tachyon
LDFLAGS := -s -w -X main.version=$(VERSION)

.PHONY: build run fmt vet lint test test-integration test-e2e fuzz bench bench-e2e web clean dev-up dev-down

build:
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) ./cmd/tachyon

run:
	go run ./cmd/tachyon

fmt:
	gofmt -w .

vet:
	go vet ./...

lint:
	golangci-lint run

test:
	go test -race ./...

test-integration:
	go test -tags integration -race -p 2 ./...

test-e2e:
	go test -tags e2e -race ./test/e2e/...

fuzz:
	@for pkg in $$(go list ./...); do \
		for fn in $$(go test -list='^Fuzz' "$$pkg" 2>/dev/null | grep '^Fuzz'); do \
			echo "Fuzzing $$pkg $$fn"; \
			go test -fuzz="^$${fn}$$" -fuzztime=20s "$$pkg" || exit 1; \
		done; \
	done

bench:
	./benchmarks/micro.sh

bench-e2e:
	WRITE_RESULTS=1 ./benchmarks/overhead.sh

web:
	cd web && npm ci && npm run build

clean:
	rm -rf bin/ coverage.out coverage.html *.cov

dev-up:
	docker compose -f docker-compose.dev.yml up -d

dev-down:
	docker compose -f docker-compose.dev.yml down
