SHELL := /bin/bash

.PHONY: dev-setup lint typecheck test check up migrate

dev-setup:
	bash scripts/dev_setup.sh

lint:
	uv run ruff check .
	uv run ruff format --check .
	uv run lint-imports

typecheck:
	uv run pyright

test:
	source scripts/setup-test-db.sh && uv run pytest $(PYTEST_ARGS)

check: lint typecheck test

up:
	docker compose up --build -d

migrate:
	uv run alembic upgrade head
