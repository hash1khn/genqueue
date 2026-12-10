COMPOSE        := docker compose -f deploy/docker-compose.yml

# Load .env if present; otherwise .env.example, whose values point at the local
# stack. So a fresh clone runs `make up && make migrate && make bench` with no setup.
ifneq ($(wildcard .env),)
include .env
else
include .env.example
endif
export

# Integration tests get their own database and Redis DB, so they never touch dev data.
TEST_DATABASE_URL ?= postgres://genqueue:genqueue@localhost:5432/genqueue_test?sslmode=disable
TEST_REDIS_URL    ?= redis://localhost:6379/1

MIGRATE := go run ./cmd/migrate

.DEFAULT_GOAL := help
.PHONY: help up down logs psql migrate migrate-down build run run-api run-relay run-worker test test-db check fmt job hooks verify bench

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

up: ## Start Postgres, Redis, RustFS (S3), Prometheus, Grafana and Jaeger; wait until healthy
	$(COMPOSE) up -d --wait

down: ## Stop the stack (data is kept; add -v to the compose command to wipe it)
	$(COMPOSE) down

logs: ## Follow container logs
	$(COMPOSE) logs -f

psql: ## Open psql inside the Postgres container
	$(COMPOSE) exec postgres psql -U genqueue -d genqueue

migrate: ## Apply all pending migrations
	$(MIGRATE) up

migrate-down: ## Roll back the most recent migration
	$(MIGRATE) down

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

test-db: ## Create and migrate the test database (genqueue_test)
	@$(COMPOSE) exec -T postgres psql -U genqueue -d genqueue -tAc \
		"SELECT 1 FROM pg_database WHERE datname = 'genqueue_test'" | grep -q 1 \
		|| $(COMPOSE) exec -T postgres createdb -U genqueue genqueue_test
	@DATABASE_URL="$(TEST_DATABASE_URL)" $(MIGRATE) up >/dev/null

fmt: ## Format all Go code
	gofmt -w .

check: ## Everything a commit must pass: gofmt, go vet, staticcheck, then make test
	@unformatted=$$(gofmt -l .); if [ -n "$$unformatted" ]; then \
		echo "gofmt needed (run make fmt):"; echo "$$unformatted"; exit 1; fi
	go vet ./...
	go tool staticcheck ./...
	$(MAKE) test

verify: ## Check the post-load-test invariants (waits up to WAIT, default 60s, for jobs to drain)
	@LOG_LEVEL=warn go run ./cmd/verify -wait $(or $(WAIT),60s)

bench: ## Run the k6 load tests (k6 in Docker) and write docs/benchmarks.md; ONLY=steady,burst for some
	go run ./cmd/bench $(if $(ONLY),-only $(ONLY))

hooks: ## Install the git pre-push hook that runs make check
	git config core.hooksPath .githooks
	@echo "pre-push hook installed: make check runs before every git push"

job: ## Show one job's state: make job ID=<generation id>
	@test -n "$(ID)" || { echo "usage: make job ID=<generation id>"; exit 1; }
	@$(COMPOSE) exec -T postgres psql -U genqueue -d genqueue -P pager=off \
		-c "SELECT status, attempts, max_attempts, lease_owner, lease_expires_at, cancel_requested, gpu_ms_total, last_error FROM genqueue.generations WHERE id = '$(ID)'" \
		-c "SELECT attempt, worker_id, outcome, gpu_ms, gpu_ms_estimated, started_at, finished_at FROM genqueue.generation_attempts WHERE generation_id = '$(ID)' ORDER BY attempt" \
		-c "SELECT available_at FROM genqueue.outbox WHERE generation_id = '$(ID)'"
	@for s in gen:q:high gen:q:low gen:q:dead; do \
		$(COMPOSE) exec -T redis redis-cli --no-raw XRANGE $$s - + | grep -q "$(ID)" && echo "in stream $$s"; done; \
	echo "pending (stream, consumer, idle ms, deliveries):"; \
	for s in gen:q:high gen:q:low; do \
		$(COMPOSE) exec -T redis redis-cli XPENDING $$s workers - + 100; done
