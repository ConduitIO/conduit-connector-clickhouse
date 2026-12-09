VERSION=$(shell git describe --tags --dirty --always)

.PHONY: build
build:
	go build -ldflags "-X 'github.com/conduitio-labs/conduit-connector-clickhouse.version=${VERSION}'" -o conduit-connector-clickhouse cmd/connector/main.go

# URL of the real ClickHouse server the acceptance and integration tests use.
# `make up` starts one (clickhouse-server) with docker compose.
CLICKHOUSE_URL ?= clickhouse://default:password@localhost:9000/default

.PHONY: test
test:
	CLICKHOUSE_URL=$(CLICKHOUSE_URL) go test $(GOTEST_FLAGS) -count=1 -race ./...

.PHONY: up
up:
	docker compose -f test/docker-compose.yml up --quiet-pull -d --wait

.PHONY: down
down:
	docker compose -f test/docker-compose.yml down -v

.PHONY: lint
lint:
	golangci-lint run

.PHONY: generate
generate:
	go generate ./...

.PHONY: install-tools
install-tools:
	@echo Installing tools from tools/go.mod
	@go list -modfile=tools/go.mod tool | xargs -I % go list -modfile=tools/go.mod -f "%@{{.Module.Version}}" % | xargs -tI % go install %
	@go mod tidy
