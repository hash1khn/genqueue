COMPOSE        := docker compose -f deploy/docker-compose.yml
MIGRATIONS_DIR := migrations

# Load .env if present; otherwise fall back to the local stack's defaults.
-include .env
export
DATABASE_URL ?= postgres://genqueue:genqueue@localhost:5432/genqueue?sslmode=disable

GOOSE := goose -dir $(MIGRATIONS_DIR) postgres "$(DATABASE_URL)"

.DEFAULT_GOAL := help
.PHONY: help up down logs psql migrate migrate-down test check-goose

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

up: ## Start Postgres and Redis, wait until healthy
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

test: ## Run all tests with the race detector
	go test -race ./...

check-goose:
	@command -v goose >/dev/null 2>&1 || { \
		echo "goose not found. Install it with:"; \
		echo "  go install github.com/pressly/goose/v3/cmd/goose@latest"; \
		exit 1; }
