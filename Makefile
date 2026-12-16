COMPOSE := docker compose -f infra/docker-compose.yml
PY      := uv run python -m

.DEFAULT_GOAL := help
.PHONY: help install lint test up down build restart ps logs analytics-db \
        backfill bronze silver gold quality export pipeline

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

# --- Development -------------------------------------------------------

install: ## Install Python dependencies with uv
	uv sync

lint: ## Run ruff
	uv run ruff check .

test: ## Run pytest
	uv run pytest

# --- Infrastructure ----------------------------------------------------

up: ## Build the Airflow image and start MinIO, Postgres, Airflow and Grafana
	$(COMPOSE) up -d --build --remove-orphans

down: ## Stop the stack (volumes are kept)
	$(COMPOSE) down

build: ## Rebuild the Airflow image
	$(COMPOSE) build airflow

restart: down up ## Restart the stack

ps: ## Show service status
	$(COMPOSE) ps

logs: ## Follow logs (make logs s=airflow for one service)
	$(COMPOSE) logs -f $(s)

analytics-db: ## Create the analytics DB and roles on an existing Postgres volume (run once)
	$(COMPOSE) up -d postgres
	$(COMPOSE) exec -T postgres sh -c 'until pg_isready -U airflow; do sleep 1; done'
	$(COMPOSE) exec -T postgres psql -U airflow -d airflow < infra/postgres-init/01-analytics.sql

# --- Pipeline (run locally against the running stack) ------------------

backfill: ## Load history into bronze (make backfill start=2024-01-01 end=2025-12-31; default last 2 years)
	$(PY) ingestion.backfill $(if $(start),--start $(start)) $(if $(end),--end $(end))

bronze: ## Ingest weather + consumption into the bronze layer
	$(PY) storage.delta_writer

silver: ## Bronze -> silver transforms
	$(PY) transform.silver_weather
	$(PY) transform.silver_consumption

gold: ## Silver -> gold join
	$(PY) transform.gold_joined

quality: ## Run data quality checks
	$(PY) quality.checks

export: ## Export the gold table to the analytics DB for Grafana
	$(PY) storage.export_to_postgres

pipeline: bronze silver gold quality export ## Run the whole pipeline end to end
