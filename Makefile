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

.PHONY: test-upgrade
test-upgrade:
	CLICKHOUSE_URL=$(CLICKHOUSE_URL) test/upgrade/run.sh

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
	# -mod=mod: specgen builds a program inside this module and needs go.sum entries
	# (gopkg.in/yaml.v3) that go mod tidy does not keep; a read-only go.sum fails there.
	GOFLAGS=-mod=mod go generate ./...

.PHONY: install-tools
install-tools:
	@echo Installing tools from tools/go.mod
	@go list -modfile=tools/go.mod tool | xargs -I % go list -modfile=tools/go.mod -f "%@{{.Module.Version}}" % | xargs -tI % go install %
	@go mod tidy
