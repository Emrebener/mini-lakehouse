.PHONY: setup up down warehouse lint test test-integration dev load backfill backfill-all full-refresh compact reclaim maintain climate climate-check spark-image test-spark

CURRENT_YEAR := $(shell date -u +%Y)

# The warehouse that `backfill` and `backfill-all` write to: WAREHOUSE=..., else
# LAKEHOUSE_WAREHOUSE from the environment, else the main one. A warehouse other than the main
# one records its runs in a Dagster instance of its own, so the main instance's partitions keep
# saying what the main warehouse holds.
WAREHOUSE ?= $(or $(LAKEHOUSE_WAREHOUSE),lakehouse)
ifeq ($(WAREHOUSE),lakehouse)
BACKFILL_HOME := $(PWD)/.dagster_home
PREPARE_HOME := true
else
BACKFILL_HOME := $(PWD)/.dagster_homes/$(WAREHOUSE)
PREPARE_HOME := mkdir -p $(BACKFILL_HOME) && cp .dagster_home/dagster.yaml $(BACKFILL_HOME)/dagster.yaml
endif

setup:
	bash scripts/setup_env.sh
	uv sync
	uv run python scripts/setup_driver.py

# `up -d --wait` alone fails while the one-shot services exit, so start the long-running
# ones, wait until they are healthy, then run lakekeeper-setup in the foreground and fail unless it exits 0.
# (`up -d` then `compose wait` raced: a setup that finished first left `wait` with no container.)
up:
	docker compose up -d --wait db lakekeeper seaweedfs
	docker compose run --rm -T lakekeeper-setup

down:
	docker compose down

# A second warehouse, with the same request body as the main one and its own bucket prefix:
# make warehouse NAME=lakehouse_full. Safe to run twice.
warehouse:
	@test -n "$(NAME)" || { echo "Usage: make warehouse NAME=lakehouse_full"; exit 1; }
	docker compose run --rm -T lakekeeper-setup $(NAME)

lint:
	uv run ruff check .
	uv run ruff format --check .

test:
	uv run pytest

test-integration:
	uv run pytest -m integration

# The Spark image (spark/Dockerfile). `make setup` does not build it: the DuckDB pipeline works
# without it.
spark-image:
	docker compose --profile spark build spark

# The tests of spark/tests/, inside the image with its Python 3.10; no service is needed. The
# folder is mounted read-only, so pytest writes no cache.
test-spark:
	docker compose --profile spark run --rm -T spark python3 -m pytest -p no:cacheprovider /opt/mini-lakehouse/spark/tests

# The Dagster UI, with the run queue from .dagster_home/dagster.yaml. The schedules and the
# automation sensor run only while this is up, and only once switched on in the UI.
dev:
	DAGSTER_HOME=$(PWD)/.dagster_home uv run dg dev

# The default years and the reference tables into RAW, then every dbt model. `dg launch` runs
# in-process, outside the run queue; the writer lock keeps it from overlapping another writer.
load:
	DAGSTER_HOME=$(PWD)/.dagster_home uv run dg launch --assets raw/ghcn_daily --partition-range "2024...$(CURRENT_YEAR)"
	DAGSTER_HOME=$(PWD)/.dagster_home uv run dg launch --assets raw/ghcn_stations,raw/ghcn_countries,raw/ghcn_states,raw/ghcn_elements
	DAGSTER_HOME=$(PWD)/.dagster_home uv run dg launch --assets group:transform

# Any range of years into RAW, in one run: make backfill YEARS=1990...1999 [WAREHOUSE=...].
# dbt builds STAGING and MARTS from all of the main warehouse's RAW, so large ranges belong in a
# second warehouse (make warehouse).
backfill:
	@test -n "$(YEARS)" || { echo "Usage: make backfill YEARS=1990...1999 [WAREHOUSE=name]"; exit 1; }
	@$(PREPARE_HOME)
	LAKEHOUSE_WAREHOUSE=$(WAREHOUSE) DAGSTER_HOME=$(BACKFILL_HOME) uv run dg launch --assets raw/ghcn_daily --partition-range "$(YEARS)"

# The full history: every year NOAA publishes, one run per range of consecutive years (NOAA has
# no files for 1751 to 1762, and a range over a past year without files fails). It refuses the
# main warehouse unless ARGS=--into-main: make warehouse NAME=lakehouse_full, then
# make backfill-all WAREHOUSE=lakehouse_full. ARGS=--dry-run lists the ranges and launches nothing.
backfill-all:
	@$(PREPARE_HOME)
	LAKEHOUSE_WAREHOUSE=$(WAREHOUSE) DAGSTER_HOME=$(BACKFILL_HOME) uv run python -m mini_lakehouse.backfill $(ARGS)

# Rebuild every dbt model from scratch, e.g. after a large backfill: merging is slow per row.
full-refresh:
	uv run python -m mini_lakehouse.dbt_runtime build --full-refresh

# Compact the tables that have too many small or delete files; ARGS=--all compacts every table.
compact:
	uv run python -m mini_lakehouse.maintenance $(ARGS)

# List the folders that dropped tables left in LAKEHOUSE_WAREHOUSE's prefix; ARGS=--apply has the
# catalog delete them. ARGS=--list-deleted lists deleted warehouses' folders;
# ARGS="--deleted-warehouse NAME" lists one, and reclaims it with --apply.
reclaim:
	uv run python -m mini_lakehouse.reclaim $(ARGS)

# Spark's maintenance of LAKEHOUSE_WAREHOUSE: what snapshot expiry would free and the orphan files,
# changing nothing; ARGS=--apply expires the snapshots and removes the orphan files, under the
# writer lock. ARGS="--keep 1 --tables marts.fct_daily_weather" changes the retention for one run;
# with --apply on lakehouse that is refused unless ARGS also has --allow-main.
maintain:
	uv run python -m mini_lakehouse.spark_runtime maintain $(ARGS)

# The climate job: station_month and station_normal from the RAW of LAKEHOUSE_CLIMATE_SOURCE
# (default lakehouse_full, only read) into LAKEHOUSE_CLIMATE_WAREHOUSE (default
# lakehouse_climate), writing only what changed, under the writer lock. ARGS=--explain also
# prints Spark's plan of the monthly query. A run that would delete more than
# LAKEHOUSE_MAX_DELETE_SHARE of a table's rows is refused unless ARGS=--allow-mass-delete.
climate:
	uv run python -m mini_lakehouse.spark_runtime climate $(ARGS)

# The job's monthly half over LAKEHOUSE_WAREHOUSE's RAW (default lakehouse, only read) into the
# namespace climate_check of LAKEHOUSE_CLIMATE_WAREHOUSE, compared with LAKEHOUSE_WAREHOUSE's
# marts.fct_station_month; fails if any station-month differs. ARGS=--allow-mass-delete as above.
climate-check:
	uv run python -m mini_lakehouse.climate_check $(ARGS)
