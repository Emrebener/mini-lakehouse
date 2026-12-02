.PHONY: setup up down lint test test-integration

setup:
	bash scripts/setup_env.sh
	uv sync
	uv run python scripts/setup_driver.py

# `up -d --wait` alone fails while the one-shot services exit, so start the long-running
# ones, wait until they are healthy, then wait for lakekeeper-setup and fail unless it exited 0.
up:
	docker compose up -d --wait db lakekeeper seaweedfs
	docker compose up -d lakekeeper-setup
	docker compose wait lakekeeper-setup || { docker compose logs lakekeeper-setup; exit 1; }

down:
	docker compose down

lint:
	uv run ruff check .
	uv run ruff format --check .

test:
	uv run pytest

test-integration:
	uv run pytest -m integration
