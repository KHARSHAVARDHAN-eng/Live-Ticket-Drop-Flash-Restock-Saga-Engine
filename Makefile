SHELL := /bin/bash
.DEFAULT_GOAL := help

ifneq (,$(wildcard .env))
	include .env
	export
endif

SERVER_PORT ?= 8081
POSTGRES_HOST ?= localhost
POSTGRES_PORT ?= 5435
POSTGRES_DB ?= ticketdrop
POSTGRES_USER ?= ticketdrop
POSTGRES_PASSWORD ?= ticketdrop_dev_password
DB_URL ?= jdbc:postgresql://$(POSTGRES_HOST):$(POSTGRES_PORT)/$(POSTGRES_DB)
DB_USER ?= $(POSTGRES_USER)
DB_PASSWORD ?= $(POSTGRES_PASSWORD)
REDIS_HOST ?= localhost
REDIS_PORT ?= 6380
IMAGE_NAME ?= ticket-drop-saga-engine
IMAGE_TAG ?= local

export SERVER_PORT POSTGRES_HOST POSTGRES_PORT POSTGRES_DB POSTGRES_USER POSTGRES_PASSWORD
export DB_URL DB_USER DB_PASSWORD REDIS_HOST REDIS_PORT

.PHONY: help up down restart ps logs migrate seed db-reset check test test-integration verify benchmark build docker-build run healthz clean

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n\nTargets:\n"} /^[a-zA-Z0-9_-]+:.*?##/ { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

up: ## Start PostgreSQL (5435) and Redis (6380) via Docker Compose and wait until healthy
	docker compose up -d --wait

down: ## Stop Docker Compose services
	docker compose down

restart: down up ## Restart PostgreSQL and Redis

ps: ## Show Docker Compose service status
	docker compose ps

logs: ## Follow Docker Compose logs
	docker compose logs -f

migrate: ## Apply Flyway SQL migrations to PostgreSQL
	./mvnw -B flyway:migrate

seed: ## Apply idempotent seed data to PostgreSQL
	docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U "$(POSTGRES_USER)" -d "$(POSTGRES_DB)" < db/seed/seed.sql

db-reset: ## Recreate PostgreSQL volume, restart, migrate, and seed
	docker compose down -v
	docker compose up -d --wait
	$(MAKE) migrate
	$(MAKE) seed

check: ## Run Maven enforcer and Checkstyle static analysis
	./mvnw -B validate

test: ## Run unit tests and static checks (no external services required)
	./mvnw -B test

test-integration: ## Run integration tests (requires Postgres on 5435 and Redis on 6380)
	./mvnw -B verify -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false

verify: ## Run full static checks, unit tests, and integration tests
	./mvnw -B verify

benchmark: ## Run reproducible local concurrency and throughput benchmarks
	./mvnw -B test-compile failsafe:integration-test failsafe:verify -Pbenchmark

build: ## Build executable Spring Boot JAR (skipping tests)
	./mvnw -B clean package -DskipTests

docker-build: ## Build multi-stage Docker image
	docker build -t $(IMAGE_NAME):$(IMAGE_TAG) .

run: ## Run the Spring Boot application locally on port 8081
	./mvnw spring-boot:run

healthz: ## Query live GET /healthz endpoint
	@curl -i -sS "http://127.0.0.1:$(SERVER_PORT)/healthz"
	@echo ""

clean: ## Clean Maven build output
	./mvnw -B clean
