.DEFAULT_GOAL := help
IMAGE ?= runcloud/progress-service:dev
PORT ?= 8105

.PHONY: help install lint format test run worker migrate schema docker-build

help: ## Show available commands
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-14s %s\n", $$1, $$2}'

install: ## Install dependencies (incl. dev tools) from uv.lock
	uv sync --frozen

lint: ## Lint and check formatting
	uv run ruff check .
	uv run ruff format --check .

format: ## Auto-fix lint issues and format code
	uv run ruff check --fix .
	uv run ruff format .

test: ## Run tests (database tests run only if TEST_DATABASE_URL is set)
	uv run pytest -v

run: ## Run the service locally with auto-reload (needs DATABASE_URL, see .env.example)
	uv run uvicorn --factory app.main:create_app --reload --port $(PORT)

worker: ## Run the Kafka consumer locally (needs DATABASE_URL and KAFKA_BOOTSTRAP_SERVERS)
	uv run python -m app.worker

schema: ## Regenerate schema.graphql (the published GraphQL contract) from the code
	APP_ENV=test DATABASE_URL=postgresql+psycopg://x:y@127.0.0.1:1/x AUTH_TENANT_ID=00000000-0000-0000-0000-000000000000 \
	  AUTH_OIDC_METADATA_URL=https://x.invalid/.well-known/openid-configuration AUTH_AUDIENCE=x \
	  uv run python -c "from app.core.config import get_settings; from app.graphql.schema import build_schema; print(build_schema(get_settings()).as_str())" > schema.graphql

migrate: ## Apply database migrations to DATABASE_URL
	uv run alembic upgrade head

docker-build: ## Build the Docker image
	docker build -t $(IMAGE) .
