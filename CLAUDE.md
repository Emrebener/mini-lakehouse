# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A self-hosted Iceberg lakehouse on NOAA's GHCN-Daily weather data, built to learn data engineering
and to show it. The data flow:

- A Python sync (`src/mini_lakehouse/sync.py`) compares each year of NOAA's files with
  `raw.ghcn_daily` and writes only the rows that are new, changed or gone. The reference files
  (stations, countries, states) and the committed element list (`reference/ghcn_elements.csv`)
  are synced the same way.
- dbt (`dbt-oss`, dbt v2) builds `staging` and `marts` from RAW, as incremental merges.
- Dagster runs both. Storage is SeaweedFS (S3 and STS), the catalog is Lakekeeper (Iceberg REST,
  on Postgres), and the engine is DuckDB 2.0.1, in Python and in dbt.

Background documents:

- The design spec is `docs/superpowers/specs/2026-11-30-mini-lakehouse-design.md`. Its sections 6
  and 15 list behaviour verified on the pinned versions; section 17 lists what changed during the
  build.
- The implementation plan is `docs/superpowers/plans/2026-12-01-mini-lakehouse.md`.
- `docs/measurements.md` holds every number measured on real data. Quote numbers from there, not
  from memory.
- `docs/postponed.md` lists what the first version leaves out and what is known about each item.

`EXERCISES.md` is the owner's learning path. Don't implement exercises unless asked.

## Commands

```bash
make setup                 # .env (once, kept afterwards), uv sync, libduckdb 2.0.1 + driver manifest
make up                    # Postgres, Lakekeeper, SeaweedFS; bootstraps the catalog and the warehouse
make down                  # stops the services; the volumes stay
make lint                  # ruff check + ruff format --check
make test                  # unit tests, offline (pytest's addopts deselects integration)
make test-integration      # needs `make up`; runs in a throwaway warehouse, never reads NOAA
uv run pytest tests/integration/test_sync.py::test_unchanged_source_writes_nothing -m integration

make load                  # NOAA 2024..current year + reference tables into RAW, then dbt build
make warehouse NAME=lakehouse_full   # a second warehouse (scripts/lakekeeper_setup.sh NAME)
make backfill YEARS=1990...1999      # WAREHOUSE=name for a second warehouse
make backfill-all WAREHOUSE=lakehouse_full   # every year NOAA publishes, one run per range;
                           # refuses `lakehouse` without ARGS=--into-main; ARGS=--dry-run plans only
make full-refresh          # dbt build --full-refresh, under the writer lock
make compact               # compaction where needed; ARGS=--all forces every maintained table
make dev                   # Dagster UI on http://127.0.0.1:3000 with .dagster_home

uv run dg check defs       # the code location loads
uv run python -m mini_lakehouse.dbt_runtime build --select stg_ghcn__stations   # dbt, done right
```

`make load`, `make backfill`, `make backfill-all` and `make dev` set `DAGSTER_HOME` to
`.dagster_home`; run history lives there (git-ignored, except `dagster.yaml`). For a warehouse
other than `lakehouse`, the backfill targets use `.dagster_homes/<warehouse>` instead, with a copy
of the same `dagster.yaml`, so the main instance's partitions keep matching the main warehouse. Warnings from inside
`dagster`, `dagster_dbt` and `sqlglot` during the integration tests are expected.

## Architecture: the parts that span several files

**One DuckDB version everywhere (spec 6.5).** dbt-oss downloads its own DuckDB 1.5.4 driver, and
tables that 1.5.4 updates or deletes rows in cannot be read by DuckDB 2.0.1.

- `scripts/setup_driver.py` downloads DuckDB's official `libduckdb.so` 2.0.1 (checksum pinned) and
  writes an ADBC driver manifest to `.drivers/manifests/duckdb.toml`.
- `dbt_runtime.dbt_env` puts that folder on `ADBC_DRIVER_PATH` and also sets `TZ=UTC`, dbt's
  telemetry switches, and the `LAKEHOUSE_*` values that `profiles.yml` and `catalogs.yml` read.
- `dbt_runtime.check_driver` fails with `DriverMismatch` when the library's version differs from the
  `duckdb` Python package.
- **Never run plain `dbt`.** Use `uv run python -m mini_lakehouse.dbt_runtime <dbt args>`
  (`run_dbt`): it checks the driver, takes the writer lock and applies `dbt_env`. Without
  `dbt_env`, dbt loads its own DuckDB and stores timestamps in the host's zone, which moves every
  watermark (spec section 17, R20). So `dbt_env` sets `MINI_LAKEHOUSE_DBT_ENV=1`, and
  `catalogs.yml` raises a compiler error without it: plain `dbt parse` fails before it reaches
  the catalog. `catalogs.yml` has no default warehouse or endpoint.
- Under Dagster, `dbt_project.dbt_environment` applies `dbt_env` to `os.environ` around each
  `DbtCliResource.cli` call, because `.cli` has no `env` parameter. `DBT_EXECUTABLE` is the venv's
  `dbt`.
- Never install `dbt-core`, `dbt` or a dbt adapter package: they collide with `dbt-oss`.

**One writer at a time (spec 8.6).** The dbt watermarks assume that commits land in the order of
their `_updated_at` stamps.

- `lakehouse.writer_lock` is an `flock` on `.lakehouse.lock`. It is per open file, so it is **not
  reentrant**: never take it twice in one process.
- Who takes it: `LakehouseResource.writer()` (every RAW asset and the compaction op), the dbt asset
  in `defs/dbt.py` (once, around the whole build; it calls dbt through `DbtCliResource`, not
  `run_dbt`), `run_dbt`, and `maintenance.main`. `sync_table` and `compact` do not take it: their
  callers do.
- `.dagster_home/dagster.yaml` also caps Dagster at one run at a time. `dg launch` (used by the
  Makefile) runs in-process and skips that queue; the lock covers it.

**How a deletion flows.**

- RAW: a row missing from the source gets `_deleted_at`; it is never removed. A row that comes back
  is updated and `_deleted_at` cleared. `sync_table` raises `DeleteGuardError` before writing if
  more than `LAKEHOUSE_MAX_DELETE_SHARE` (default 0.05) of the scope's live rows would be marked.
  The override is `allow_mass_delete=True` in Python, or a higher share through the environment or
  the `lakehouse` resource's `max_delete_share`.
- STAGING keeps deleted rows with `is_deleted = true`.
- MARTS hold no deleted rows. dbt's merge cannot delete, so a mart writes each row to remove with
  `_is_deleted = true` and the post-hook `delete_tombstones()` deletes it. Merge and delete are two
  commits.
- Difference marts compare with `{{ this }} where not _is_deleted` (R22), so a tombstone left by an
  interrupted run never removes a live row. `fct_daily_weather` writes a tombstone only for a
  station-day it holds (R11).

**dbt model rules (spec 8.5).**

- Every model is `incremental` with `merge` and a `unique_key`. No `table` and no `view`: `table` is
  DROP, CREATE, INSERT (not atomic), and `view` fails on Iceberg. No `CREATE OR REPLACE` on Iceberg.
- dbt's merge updates every matched row, so a model selects only the rows it must write:
  - **watermark models** (`stg_ghcn__observations`, `fct_daily_weather`) read rows with
    `_updated_at` newer than `{{ watermark() }}`;
  - **difference models** (the other five) compute their full result and `except` what they hold.
- A second build with nothing changed must write no snapshot. Tests assert this for every model.
- `stg_ghcn__observations` and `fct_daily_weather` are partitioned by a post-hook after their first
  build, so that build's file lands in partition spec 0. `make compact` rewrites such a table once,
  every file, into the default spec (R32).
- `--full-refresh` inserts into `<model>__dbt_tmp`, renames the live table to `__dbt_backup`,
  renames the new one into place and drops the backup (seen in `dbt_project/logs/dbt.log`, which
  any dbt run creates; git-ignored, so absent on a fresh clone). The
  model's snapshot history starts again, its old files stay in the store, and the new file is in
  spec 0 again.
- Adding a column to an incremental model fails the next plain build with a binder error ("does
  not have a column with name ..."): rebuild that model and its children with `--full-refresh`.
- In `dbt_project.yml` and `catalogs.yml`, anything that varies comes from `env_var`, never `var`.
  `persist_docs` and `grants` stay off.
- `macros/generate_schema_name.sql` keeps the schemas exactly `staging` and `marts`.
- dbt-oss 2.0.11 stores a BIGINT expression as a 32-bit INTEGER column (spec 17, M3), so the
  models cast to `integer`, which is what is stored. Whether a dbt model can store a 64-bit
  column at all was not checked.
- Generic test inputs use the `arguments:` key. The custom test `is_between` is in `tests/generic/`.

**Python-to-dbt lineage depends on matching keys.** The dbt source `raw` in
`models/staging/_ghcn__sources.yml` makes `raw.ghcn_daily` the asset `raw/ghcn_daily`, the key of
the Python asset. Models are keyed `[schema, name]`. Renaming the source, a table or a `+schema`
breaks lineage and `tests/unit/test_definitions.py`.

**Dagster.**

- `definitions.py` loads everything under `defs/`: `ingestion.py` (RAW assets and their two
  blocking checks: a failure fails the run after the sync commits, and `DBT_AFTER_UPSTREAM` holds
  back the dbt models whose RAW parent failed),
  `dbt.py`, `automation.py`, `maintenance.py`, `resources.py`.
- `raw/ghcn_daily` has one partition per year from 1750 (`YEARS`, fixed when the code loads) and
  `BackfillPolicy.single_run()`: a range is one run that syncs year by year, one commit each.
- The current UTC year with no NOAA files yet is skipped; any other year without files fails with
  `SourceError`.
- `SourceError` and `DeleteGuardError` become `dg.Failure(allow_retries=False)`. HTTP and connection
  errors propagate and the asset's `RetryPolicy` retries them (R24).
- The daily refresh is **two schedules on one cron** (`daily_refresh`, `daily_reference_refresh`):
  a schedule can only launch its own job. dbt follows through `eager()` without its
  `any_deps_missing` guard, run by `default_automation_condition_sensor`. Nothing runs until both
  schedules and the sensor are switched on in the UI.
- `dbt_project.py` runs `dbt parse` under `dg dev`, or when `target/manifest.json` is missing. After
  editing dbt files outside `dg dev`, run `uv run python -m mini_lakehouse.dbt_runtime parse`
  before `dg launch`, so Dagster sees the new models and tests.

**Compaction (`maintenance.py`).** DuckDB 2.0.1's `iceberg_rewrite_data_files` picks data files by
size only, never rewrites a lone file, and takes no partition filter. `compaction_reasons` judges
each partition the rewrite can reach (R30, R31): position-delete rows at least
`LAKEHOUSE_COMPACT_DELETE_SHARE` (0.10) of its data rows, at least `LAKEHOUSE_COMPACT_DELETE_FILES`
(100) delete files, or more than `LAKEHOUSE_COMPACT_SMALL_FILES` (100) small files that share it
(R27). Data files of an older partition spec always count (R32). A table-wide count would start a
round every week under the daily refresh. `compact`, `compact_all` and `needs_compaction` take a
`Thresholds`; without one they read the environment. Every rewrite leaves the replaced files in
the store; nothing frees them.

**Settings** come from the environment (`settings.Settings.from_env`): `LAKEHOUSE_CATALOG_URI`,
`LAKEHOUSE_WAREHOUSE` (default `lakehouse`), `GHCN_SOURCE_ROOT` (default `s3://noaa-ghcn-pds`),
`LAKEHOUSE_MEMORY_LIMIT` (3GB), `LAKEHOUSE_THREADS` (4), `LAKEHOUSE_LOCK_PATH`,
`LAKEHOUSE_MAX_DELETE_SHARE` (0.05), and the three compaction thresholds above. Threads matter: at 3GB, 6 threads ran dbt's `unique` test on
`fct_daily_weather` out of memory in 3 of 4 runs (`docs/measurements.md`).

**No storage keys in clients.** Only Lakekeeper's warehouse credential holds one. DuckDB attaches
with `AUTHORIZATION_TYPE 'none'` and gets per-table credentials from the catalog. The SeaweedFS IAM
file is rendered by Compose from `.env` (`configs:` in `compose.yaml`), so no secret is committed.

## Testing conventions

- Unit tests need no services and no network (once DuckDB's `httpfs` is in its extension cache:
  `test_changes.py` installs it; CI installs it first). Integration tests carry
  `pytestmark = pytest.mark.integration` and need `make up`.
- No test reads NOAA. `tests/support/ghcn_fixture.py` writes a NOAA-layout source into `tmp_path`
  (Parquet with NOAA's seven in-file columns; `ELEMENT` and `YEAR` exist only in the path) and
  copies trimmed real reference files from `tests/fixtures/ghcn/`. CI sets
  `GHCN_SOURCE_ROOT=/nonexistent` so a test that used the real source would fail.
- `BASE` and `CHANGED_2025` in the fixture define every expected count. `CHANGED_2025` corrects one
  value, withdraws two rows and adds one.
- **The test warehouse:** the session fixture `test_settings` creates `test_<8 hex>` with
  `create_warehouse`, which runs `scripts/lakekeeper_setup.sh <name>` on the host,
  with its own lock file and `max_delete_share=1.0`, and deletes it at the end. The `lake` fixture
  drops every table first, so each test starts empty. The real `lakehouse` warehouse is never
  touched. Dropped tables and deleted warehouses leave their files in the bucket.
- Helpers in `tests/integration/conftest.py`: `sync_year`, `load_raw` (2024, 2025 and the four
  reference tables), `build(test_settings, *select)` (asserts dbt succeeded).
- "Writes nothing" is asserted with snapshot IDs (`latest_snapshot_id`) or snapshot counts, and
  "writes only these rows" with `iceberg_metadata` record counts since a sequence number
  (`test_dbt_marts.py::rows_written_since`).
- End-to-end tests use `dg.materialize` with explicit resources pointed at the test warehouse and
  the fixture. Range backfills are simulated with the `dagster/asset_partition_range_start` and
  `_end` run tags. Automation is tested with `dg.evaluate_automation_conditions`.
- TDD: write the test, watch it fail, then implement.

## Version constraints

- Python `>=3.13,<3.14`: `dagster-dbt` 0.29.31 requires Python below 3.14.
- Pins: `duckdb==2.0.1`, `dbt-oss==2.0.11`, `dagster==1.13.31`, `dagster-dbt==0.29.31`. Images:
  `quay.io/lakekeeper/catalog:v0.15.1`, `chrislusf/seaweedfs:4.36`, `postgres:17`,
  `curlimages/curl:8.11.1` (the setup job).
- `scripts/setup_driver.py` pins the libduckdb version and SHA-256. Changing `duckdb` means changing
  both, or `check_driver` stops every dbt run.
- Linux x86-64 only: the driver manifest names `linux_amd64`, and `seaweedfs.localhost` must resolve
  to loopback on the host.
- Before using a CLI flag, config key or function option that the code does not already use, check
  `--help`, the docs or the installed source. Several obvious ones do not exist on these versions
  (spec 6.6 and `docs/postponed.md`).
