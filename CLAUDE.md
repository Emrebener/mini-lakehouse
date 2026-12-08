# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A self-hosted Apache Iceberg lakehouse on NOAA's GHCN-Daily weather data: a portfolio piece that
the owner must be able to explain in an interview.

- **RAW:** a Python sync (`src/mini_lakehouse/sync.py`, DuckDB 2.0.1) compares each year of NOAA's
  files, the reference files and the committed `reference/ghcn_elements.csv` with the table, and
  writes only the rows that are new, changed or gone. Gone rows are marked, never removed.
- **STAGING and MARTS:** dbt (`dbt-oss` 2.0.11, dbt v2, on DuckDB 2.0.1) builds them with
  incremental merges.
- **Spark** (4.1.4 with Iceberg 1.12.0, local mode, one container per job, started by
  `src/mini_lakehouse/spark_runtime.py`) does table maintenance (snapshot expiry and orphan
  files) and one batch job, the climate job, over the full history. It does not replace DuckDB
  anywhere. `src/mini_lakehouse/reclaim.py` frees dropped tables' folders through the catalog's
  purge, without Spark.
- **Dagster** runs the sync, dbt and the weekly compaction and maintenance. Storage is SeaweedFS
  (S3 and STS) and the catalog is Lakekeeper (Iceberg REST, on Postgres), in Docker Compose. The
  pipeline runs on the host with `uv`.

The owner's machine has three warehouses: `lakehouse`, the main one (2024 to 2026 as loaded on
2026-12-02, every layer; on 2026-12-06 its two compacted tables were expired once by hand and its
dead folders reclaimed), `lakehouse_full` (the full history, RAW only), and `lakehouse_climate`
(the climate job's tables). The folders of deleted warehouses were reclaimed by 2026-12-08
(`docs/measurements.md`, "The steps on `lakehouse` and the rest of the bucket").

## Hard rules

Breaking one of these breaks the project. The link after each gives the detail.

1. **Never run plain `dbt`.** Run `uv run python -m mini_lakehouse.dbt_runtime <dbt args>`: it
   checks the driver, takes the writer lock, and sets `TZ=UTC`, the DuckDB 2.0.1 driver manifest
   and the marker `catalogs.yml` requires. Plain `dbt` stops at parse on purpose.
   [dbt.md](docs/dbt.md#how-dbt-is-run)
2. **Never install `dbt-core`, `dbt` or a dbt adapter package.** They collide with `dbt-oss`.
3. **One DuckDB version.** `duckdb` in `pyproject.toml` and `VERSION` and `SHA256` in
   `scripts/setup_driver.py` change together; otherwise `check_driver` raises `DriverMismatch` and
   every dbt run stops. Rows that dbt's own DuckDB 1.5.4 updates or deletes make a table unreadable
   to 2.0.1. [architecture.md](docs/architecture.md#one-duckdb-version)
4. **The writer lock (`lakehouse.writer_lock`) is not reentrant: never take it twice in one
   process,** and never call `run_dbt` while holding it. Who takes it, and why there is one:
   [architecture.md](docs/architecture.md#one-writer-at-a-time)
5. **Every dbt model is `incremental` with `merge` and a `unique_key`, and selects only the rows it
   must write.** No `table`, no `view`, no `CREATE OR REPLACE` on Iceberg. A second build with
   nothing changed must write no snapshot. [dbt.md](docs/dbt.md#writing-or-changing-a-model)
6. **`env_var`, never `var`, in `dbt_project.yml` and `catalogs.yml`.** `persist_docs` and
   `grants` stay off. [dbt.md](docs/dbt.md#configuration-files)
7. **Keep the names that carry lineage:** the dbt source `raw` and its tables, the `+schema`
   values, and `macros/generate_schema_name.sql`. The dbt source makes `raw.ghcn_daily` the asset
   `raw/ghcn_daily`, the Python asset's key; renaming breaks the graph and
   `tests/unit/test_definitions.py`. [architecture.md](docs/architecture.md#assets-and-lineage)
8. **Tests never read NOAA, never write to `lakehouse`, and never touch `lakehouse_full` or
   `lakehouse_climate`.** They use the fixture (`tests/support/ghcn_fixture.py`) and a throwaway
   warehouse `test_<8 hex>`, which is also the climate job's source and target in tests; CI's
   jobs `integration` and `spark` set `GHCN_SOURCE_ROOT=/nonexistent`.
   [development.md](docs/development.md#tests)
9. **Never write to `lakehouse_full`**: it is the evidence for the full-history measurement.
   **Write to `lakehouse` and `lakehouse_climate` only when the owner asks**:
   `docs/measurements.md` describes their state.
   `make load`, `compact`, `full-refresh`, `backfill`, `backfill-all`, `reclaim` and `maintain`
   (these two only with `ARGS=--apply`) and the dbt wrapper all use `lakehouse` unless
   `LAKEHOUSE_WAREHOUSE` says otherwise (`make backfill` and `backfill-all` also take
   `WAREHOUSE=`). `make climate` and `make climate-check` write to `lakehouse_climate`
   (`LAKEHOUSE_CLIMATE_WAREHOUSE`) and only read `lakehouse_full` and `lakehouse`; `make climate`
   holds the writer lock for its whole run, about 80 minutes
   ([measurements](docs/measurements.md#the-climate-job-over-the-full-history)). Reads are fine.
10. **No storage keys in clients.** DuckDB, in Python and in dbt, attaches without authorization
    and gets vended, per-table credentials from the catalog (`AUTHORIZATION_TYPE 'none'` in
    `lakehouse.attach`, which `connect` uses; `authorization_type: NONE` and `VENDED_CREDENTIALS`
    in `catalogs.yml`).
    Only Lakekeeper's warehouse credential holds the key. Never put an S3 key in code, profiles,
    tests or examples. [architecture.md](docs/architecture.md#access-model)
11. **Never regenerate or delete `.env`, and never remove the Compose volumes**
    (`docker compose down -v`). Lakekeeper's stored credential is encrypted with `.env`'s
    `LAKEKEEPER_PG_ENCRYPTION_KEY`; the volumes hold the catalog and every file.
    [operations.md](docs/operations.md#storage)
12. **Quote numbers only from `docs/measurements.md`,** with a link to the section, never from
    memory. Label reasoning and untested claims as such.
13. **Check before using anything new.** Confirm a CLI flag, config key or function option the
    code does not already use in `--help`, the docs or the installed source
    (`.venv/lib/python3.13/site-packages/`). Several obvious ones do not exist on these versions
    (spec section 6.6, `docs/postponed.md`).
14. **Spark runs only through `mini_lakehouse.spark_runtime`;** a job started any other way stops
    before it opens a session. **The Spark tag, the Iceberg version and the two jar checksums in
    `spark/Dockerfile` change together.** [development.md](docs/development.md#the-spark-image)

## Commands

```bash
make setup                 # .env (once, kept afterwards), uv sync, libduckdb 2.0.1 + driver manifest
make up                    # Postgres, Lakekeeper, SeaweedFS; bootstraps the catalog and the warehouse
make down                  # stops the services; the volumes stay
make lint                  # ruff check + ruff format --check
make test                  # unit tests, offline (pytest's addopts deselects integration)
make test-integration      # needs `make up` and the Spark image; a throwaway warehouse, never NOAA
make spark-image           # the Spark image (spark/Dockerfile); `make setup` does not build it
make test-spark            # spark/tests/ inside the image, on its Python 3.10; no services
make dev                   # Dagster UI on http://127.0.0.1:3000 with .dagster_home
make warehouse NAME=<name>           # a second warehouse (scripts/lakekeeper_setup.sh NAME)

# These write to a warehouse (hard rule 9):
make load                  # NOAA 2024..current year + reference tables into RAW, then dbt build
make backfill YEARS=1990...1999      # WAREHOUSE=<name> for a second warehouse
make backfill-all WAREHOUSE=<name>   # every year NOAA publishes, one run per range (what
                           # lakehouse_full holds); refuses `lakehouse` without ARGS=--into-main;
                           # ARGS=--dry-run plans only
make full-refresh          # dbt build --full-refresh, under the writer lock
make compact               # compaction where needed; ARGS=--all forces every maintained table
make reclaim               # lists the dead folders of dropped tables (reads only); ARGS=--apply has
                           # the catalog delete them; ARGS=--list-deleted, ARGS="--deleted-warehouse NAME"
make maintain              # Spark: what snapshot expiry would free, and the orphan files (reads only);
                           # ARGS=--apply expires and removes; ARGS="--keep 1 --tables ns.t" for one run
                           # (with --apply on lakehouse, refused unless ARGS also has --allow-main)
make climate               # Spark: station_month and station_normal from lakehouse_full's RAW into
                           # lakehouse_climate, writing only what changed; ARGS=--explain also
                           # prints Spark's plan of the monthly query; refuses to delete more than
                           # LAKEHOUSE_MAX_DELETE_SHARE of a table unless ARGS=--allow-mass-delete
make climate-check         # Spark's months from lakehouse's RAW into lakehouse_climate's namespace
                           # climate_check, compared with lakehouse's fct_station_month; takes
                           # ARGS=--allow-mass-delete as make climate does
uv run python -m mini_lakehouse.dbt_runtime build --select stg_ghcn__stations   # dbt, done right

uv run pytest tests/integration/test_sync.py::test_unchanged_source_writes_nothing -m integration
uv run pytest -m "integration and not spark"   # needs no Spark image (CI's job `integration`)
uv run pytest -m "integration and spark"       # the Spark tests (CI's job `spark`)
uv run dg check defs       # the code location loads
uv run dg list defs        # assets, checks, jobs, schedules, sensors, resources
```

`make load`, `backfill`, `backfill-all` and `dev` set `DAGSTER_HOME` to `.dagster_home` (run
history, git-ignored except `dagster.yaml`). For a warehouse other than `lakehouse`, the backfill
targets use `.dagster_homes/<warehouse>` with a copy of the same `dagster.yaml`.

## Where things are

| Path | What it holds |
|---|---|
| `src/mini_lakehouse/` | The package: sync, Dagster definitions (`defs/`), dbt runner, Spark runner, compaction, backfill ([module map](docs/development.md#code-layout)) |
| `spark/` | The Spark image (`Dockerfile`), the job scripts (`jobs/`, Python 3.10) and their in-image tests (`tests/`) |
| `dbt_project/` | The dbt project: `models/staging/`, `models/marts/`, `macros/`, `tests/generic/`, `dbt_project.yml`, `profiles.yml`, `catalogs.yml` |
| `tests/unit/`, `tests/integration/` | Offline tests; tests against the services (`conftest.py` has the warehouse fixtures and helpers) |
| `tests/support/ghcn_fixture.py`, `tests/fixtures/ghcn/` | The NOAA-layout fixture (`BASE`, `CHANGED_2025`) and trimmed real reference files |
| `scripts/` | `setup_env.sh` (`.env`), `setup_driver.py` (libduckdb and its manifest), `lakekeeper_setup.sh` (bootstrap, warehouses), `measurements/` (the DuckDB side of the engine comparison in `docs/measurements.md`) |
| `reference/ghcn_elements.csv` | The element list, synced into `raw.ghcn_elements` |
| `compose.yaml` | The services; SeaweedFS's IAM file is rendered from `.env` |
| `Makefile`, `pyproject.toml`, `uv.lock` | Commands; pins, pytest markers, `addopts` and `testpaths`, ruff, `dg` settings |
| `.github/workflows/ci.yml` | CI on every push, three jobs: `unit`, `integration` (without Spark) and `spark` (the image, the in-image and the Spark integration tests) |
| `.dagster_home/dagster.yaml` | Dagster's instance config: one run at a time |
| `docs/` | The guides below, measurements, postponed work, the two design specs and their plans |

Git-ignored local state: `.env`, `.drivers/`, `.lakehouse.lock`, `.tmp/` (DuckDB's spill folder,
and other local working files: [operations.md](docs/operations.md#storage)), `.dagster_home/*`
except `dagster.yaml`, `.dagster_homes/`, `dbt_project/target/` and `logs/`.

## Which doc to read

| When you need to... | Read |
|---|---|
| Understand the system; change the sync, Dagster wiring, the lock, the access model, compaction, Spark's maintenance or the climate job | [docs/architecture.md](docs/architecture.md) |
| Write or change a dbt model, test or macro; understand a dbt-oss quirk | [docs/dbt.md](docs/dbt.md) |
| Run, load, backfill, compact, maintain, reclaim or inspect the lakehouse; vacuum; run the climate job; fix a failure | [docs/operations.md](docs/operations.md) |
| Set up, run tests, understand CI; add a table, column, model, element or asset; upgrade a pin | [docs/development.md](docs/development.md) |
| Quote a time, size, memory figure or row count | [docs/measurements.md](docs/measurements.md) |
| Know why a design choice was made, or what changed during the build (R, M, F numbers) | [the design spec](docs/superpowers/specs/2026-11-30-mini-lakehouse-design.md), section 17 |
| Know why Spark is here, how it was decided, or what changed while it was built | [the Spark spec](docs/superpowers/specs/2026-12-05-spark-second-engine-design.md), sections 1, 5 and 19 |
| Know whether something was left out, tried or is known | [docs/postponed.md](docs/postponed.md) |
| See every document, one line each | [docs/README.md](docs/README.md) |

`EXERCISES.md` is the owner's learning path. Don't implement exercises unless asked.

## Working conventions

- **Test first.** Write the test, watch it fail, then implement. Unit tests (`tests/unit/`) need
  no services and no network once DuckDB's `httpfs` is cached; integration tests carry
  `pytestmark = pytest.mark.integration` and need `make up`. `BASE` and `CHANGED_2025` in the
  fixture define every expected count. "Writes nothing" is asserted with snapshot IDs, "writes only
  these rows" with `iceberg_metadata` record counts. Details:
  [development.md](docs/development.md#tests).
- **While developing, write only to test or practice warehouses.** Every command defaults to
  `lakehouse`.
- **After editing dbt files,** every `dg` command parses the project again when it loads; any
  other process that imports the definitions needs
  `uv run python -m mini_lakehouse.dbt_runtime parse` first.
- **After adding a column to an incremental model,** the next plain build fails with a binder
  error: rebuild that model and its children with `--full-refresh --select <model>+`.
- **Deletions in MARTS are tombstones**: rows written with `_is_deleted = true` and removed by the
  post-hook `delete_tombstones()`. Difference marts compare with `{{ this }} where not _is_deleted`
  (R22). [dbt.md](docs/dbt.md#patterns)

### Keeping the docs true

Change the docs in the same commit as the behaviour:

- the guide that describes it (`docs/architecture.md`, `dbt.md`, `operations.md`,
  `development.md`), and this file if a rule, command or path changes;
- `README.md` if a claim, command or number there changes;
- `docs/measurements.md` for every new measured number, with the date, the command and the
  machine; other docs link to it;
- `docs/postponed.md` when something is left out, or something is learned about a postponed item;
- `EXERCISES.md` quotes messages and counts: if a change breaks an exercise's check, tell the
  owner rather than rewriting it.

The design specs and the plans record what was designed and built (the first version, then
Spark); change only their links.

### Version constraints

- Python `>=3.13,<3.14`: dagster-dbt 0.29.31 requires Python below 3.14. The Spark jobs and
  their tests run on the Spark image's Python 3.10: nothing newer in `spark/`.
- Pins: `duckdb==2.0.1`, `dbt-oss==2.0.11`, `dagster==1.13.31`, `dagster-dbt==0.29.31`. Images:
  `quay.io/lakekeeper/catalog:v0.15.1`, `chrislusf/seaweedfs:4.36`, `postgres:17`,
  `curlimages/curl:8.11.1`. How to upgrade each:
  [development.md](docs/development.md#upgrade-a-pinned-version).
- Spark, in `spark/Dockerfile`: the image `apache/spark:4.1.4-scala2.13-java21-python3-ubuntu`,
  Iceberg 1.12.0 (`iceberg-spark-runtime-4.1_2.13` and `iceberg-aws-bundle`, each with its
  SHA-256), `pytest==9.2.0` (hard rule 14).
- Linux x86-64 only: the driver manifest names `linux_amd64`, and `seaweedfs.localhost` must
  resolve to loopback on the host.
