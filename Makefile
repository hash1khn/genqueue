COMPOSE        := docker compose -f deploy/docker-compose.yml
MIGRATIONS_DIR := migrations

# Load .env if present; otherwise fall back to the local stack's defaults.
-include .env
export
DATABASE_URL ?= postgres://genqueue:genqueue@localhost:5432/genqueue?sslmode=disable

# Integration tests get their own database and Redis DB, so they never touch dev data.
TEST_DATABASE_URL ?= postgres://genqueue:genqueue@localhost:5432/genqueue_test?sslmode=disable
TEST_REDIS_URL    ?= redis://localhost:6379/1

GOOSE := goose -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)"

.DEFAULT_GOAL := help
.PHONY: help up down logs psql migrate migrate-down build run run-api run-relay run-worker test test-db check-goose

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

up: ## Start Postgres, Redis and RustFS (S3), wait until healthy
	$(COMPOSE) up -d --wait

down: ## Stop the stack (data is kept; add -v to the compose command to wipe it)
	$(COMPOSE) down

logs: ## Follow container logs
	$(COMPOSE) logs -f

psql: ## Open psql inside the Postgres container
	$(COMPOSE) exec postgres psql -U genqueue -d genqueue

migrate: check-goose ## Apply all pending migrations
	$(GOOSE) up

migrate-down: check-goose ## Roll back the most recent migration
	$(GOOSE) down

build: ## Build api, relay and worker into bin/
	go build -o bin/ ./cmd/...

run: build ## Run api, relay and worker together; Ctrl-C stops all three
	bin/api & bin/relay & bin/worker & wait

run-api: ## Run only the API
	go run ./cmd/api

run-relay: ## Run only the relay
	go run ./cmd/relay

run-worker: ## Run only a worker
	go run ./cmd/worker

test: test-db ## Run all tests with the race detector (integration tests included)
	TEST_DATABASE_URL="$(TEST_DATABASE_URL)" TEST_REDIS_URL="$(TEST_REDIS_URL)" go test -race -p 1 ./...

test-db: check-goose ## Create and migrate the test database (genqueue_test)
	@$(COMPOSE) exec -T postgres psql -U genqueue -d genqueue -tAc \
		"SELECT 1 FROM pg_database WHERE datname = 'genqueue_test'" | grep -q 1 \
		|| $(COMPOSE) exec -T postgres createdb -U genqueue genqueue_test
	@goose -dir $(MIGRATIONS_DIR) postgres "$(TEST_DATABASE_URL)" up >/dev/null

check-goose:
	@command -v goose >/dev/null 2>&1 || { \
		echo "goose not found. Install it with:"; \
		echo "  go install github.com/pressly/goose/v3/cmd/goose@latest"; \
		exit 1; }
