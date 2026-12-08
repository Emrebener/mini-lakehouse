# Development

Working on the code: the environment, the test suites, CI, and step-by-step recipes for the
changes this project is likely to need. Read [architecture.md](architecture.md) first; the rules
for dbt models are in [dbt.md](dbt.md#writing-or-changing-a-model).

## Environment

```bash
make setup            # .env, uv sync, the DuckDB library for dbt
make up               # the services, for the integration tests
make spark-image      # the Spark image, for the Spark jobs and their tests
uv run dg check defs  # the code location loads
```

- **Python 3.13** (`.python-version`; `requires-python = ">=3.13,<3.14"` because dagster-dbt
  0.29.31 requires Python below 3.14).
- **`uv sync`** installs the pinned dependencies and the `dev` group: `dagster-dg-cli`,
  `dagster-webserver`, `pytest` and `ruff`. Their versions are fixed in `uv.lock`.
- **The DuckDB library for dbt** (`.drivers/`) is needed for everything that runs dbt against the
  lakehouse: the integration tests, `make load` and the dbt wrapper. The unit tests do not need
  it: they only parse the dbt project, and `dbt parse` loads no DuckDB driver. Checked on
  2026-12-03: with `ADBC_DRIVER_PATH` at an empty folder and `HOME` at an empty folder (so no
  driver cached by dbt either), `dbt parse` succeeded and downloaded nothing; `make test` passed
  with `.drivers/` moved aside.
- **DuckDB's `httpfs` extension** must be in DuckDB's extension cache for the unit tests to stay
  offline. `tests/unit/test_changes.py` installs it, so the first run on a fresh machine downloads
  it; CI installs it in a step of its own.

### The Spark image

`make spark-image` builds `mini-lakehouse-spark` from `spark/Dockerfile`. `make setup` does not
build it: the DuckDB pipeline works without it. The Dockerfile:

- starts from `apache/spark:4.1.4-scala2.13-java21-python3-ubuntu` (Java 21, Python 3.10);
- downloads Iceberg 1.12.0's `iceberg-spark-runtime-4.1_2.13` and `iceberg-aws-bundle` from Maven
  Central into `/opt/spark/jars/`, and stops unless each jar matches the SHA-256 written next to
  it (the value of Maven Central's `.sha256` file). No job downloads anything;
- installs `pytest==9.2.0` for the in-image tests. It is pinned in the Dockerfile on its own: it
  matched `uv.lock` when the image was written, and nothing keeps the two in step;
- sets `PYTHONPATH` to Spark's own PySpark, so plain `python3` can import it;
- runs as the user `spark` (uid 185), not as root.

The Spark tag, the Iceberg version and the two checksums change together (hard rule 14). The
runtime's name carries the Spark and Scala versions it is built for (`4.1_2.13`), and a new
version is a new jar with a new checksum.

The Compose service `spark` runs the image:

- It is behind the profile `spark`, so `make up` and a plain `docker compose up` never start it.
  `mini_lakehouse.spark_runtime` starts one container per job with
  `docker compose --profile spark run --rm`.
- Its memory limit is `LAKEHOUSE_SPARK_MEMORY` (default `3g`), and it gets no swap beyond that.
- It mounts `spark/` read-only at `/opt/mini-lakehouse/spark`, and nothing else.
- It gets no variable from `.env` and publishes no port.

A job runs only through the runner: `spark/jobs/session.py` stops a job that was started
without `LAKEHOUSE_SPARK_RUNTIME`, which only the runner sets. A job prints its result once, as
`RESULT ` and one line of JSON: at the end, or, in the maintenance job, just before a final check
that may fail the job. spark-submit prints everything the Python job writes, its traceback and
exit message included, on its own stdout; Spark's log goes to stderr. So a failed job's
`SparkJobFailed` ends with the last 40 lines of each, the job's own last, and a maintenance run
that fails its check still carries its result.

## Code layout

| Module (`src/mini_lakehouse/`) | What it holds |
|---|---|
| `settings.py` | `Settings.from_env()` and every environment variable's default; `REPO_ROOT`, `MAIN_WAREHOUSE`; `ReadOnlyWarehouse` (`spark_runtime` exports it too) |
| `lakehouse.py` | `connect` (DuckDB with the catalog attached as `lake`), `attach` (one more warehouse, with the same options), `writer_lock`, `latest_snapshot_id`, `LakehouseUnavailable` |
| `tables.py` | `TableSpec`, the five RAW tables, `ensure_table` |
| `source.py` | `GhcnSource`: the SQL that reads NOAA's files; `elements_sql` for the committed CSV |
| `changes.py` | `validate_source`, `compute_changes`, `SourceError` |
| `sync.py` | `sync_table`, `SyncResult`, `DeleteGuardError` |
| `maintenance.py` | Compaction; `python -m mini_lakehouse.maintenance` (`make compact`) |
| `backfill.py` | `python -m mini_lakehouse.backfill` (`make backfill-all`) |
| `dbt_runtime.py` | `check_driver`, `dbt_env`, `run_dbt`; `python -m mini_lakehouse.dbt_runtime` |
| `spark_runtime.py` | `run_spark`, `spark_command`, `SparkJobFailed`: runs a job of `spark/jobs/` in the Compose service ([The Spark image](#the-spark-image)); `maintain`, which runs `spark/jobs/maintenance.py` (with `apply`, it refuses a one-off retention on the main warehouse unless `allow_main=True`); `python -m mini_lakehouse.spark_runtime maintain` (`make maintain`, [operations.md](operations.md#snapshot-expiry-and-orphan-files)); `climate`, which runs `spark/jobs/climate.py`; `python -m mini_lakehouse.spark_runtime climate` (`make climate`, [operations.md](operations.md#the-climate-job)) |
| `climate_check.py` | `compare_station_months` and `differing_station_months` (Spark's `station_month` against dbt's `fct_station_month`, in DuckDB); `python -m mini_lakehouse.climate_check` (`make climate-check`) |
| `catalog.py` | Lakekeeper's REST catalog and management API: `rest`, `management`, listing tables, views and namespaces (top-level; `child_namespaces` for those under one), `table_location`, `view_location`, `drop_table`, `register_table`, `create_namespace`, `delete_warehouse`, `CatalogError` |
| `store.py` | Reads of SeaweedFS's filer through `weed shell`: `folder_bytes` and `folder_sizes` (`fs.du`, several folders in one call), `entries` (`fs.ls`), `metadata_files`, `to_filer_path` and `to_s3_uri` |
| `reclaim.py` | `purge_tables` (drops every table of a warehouse with purge, so the catalog deletes its files; refuses the main and the climate warehouse unless `allow_main=True`), `warehouse_folder`; the pure `dead_folders` and `dead_prefixes`, `find_dead`, `find_deleted`, `reclaim`, `reclaim_deleted_warehouse`; `python -m mini_lakehouse.reclaim` (`make reclaim`, [operations.md](operations.md#reclaiming-dead-folders)) |
| `dbt_project.py` | `DBT_PROJECT`, `dbt_resource`, `dbt_environment`, `prepare` |
| `definitions.py` | The Dagster code location: loads `defs/` |
| `defs/` | `ingestion.py`, `dbt.py`, `automation.py`, `maintenance.py`, `resources.py` ([architecture.md](architecture.md#dagster)) |

| File (`spark/`) | What it holds |
|---|---|
| `Dockerfile` | The image: the official Spark image, Iceberg's two jars with their SHA-256 values, and pytest ([The Spark image](#the-spark-image)) |
| `jobs/session.py` | What every job shares: `require_runtime` (the runner check), `build_session`, `emit_result` (the `RESULT ` line) |
| `jobs/maintenance.py` | The maintenance job: the audit, Iceberg's `expire_snapshots` and `remove_orphan_files`, and `remove_recent_orphans` through Iceberg's Action API ([architecture.md](architecture.md#snapshot-expiry-and-orphan-files)) |
| `jobs/audit.py` | The audit's pure functions: `snapshots_to_expire`, `files_only_expired` |
| `jobs/climate.py` | The climate job: reads RAW through the catalog `source`, creates or merges its tables through `lake` ([architecture.md](architecture.md#the-climate-job)) |
| `jobs/weather.py` | The climate job's rules as pure functions: `valid_observations`, `station_days`, `station_months`, `station_normals`, `changes` |
| `jobs/ping.py` | A smoke job that counts the rows of the tables it is given; the integration tests' `spark_job` runs it |
| `tests/` | The in-image tests of the pure functions and of the jobs' guards ([The in-image tests](#the-in-image-tests)) |

## Tests

| Suite | Command | Needs | Marker |
|---|---|---|---|
| Unit (`tests/unit/`) | `make test` (`uv run pytest`) | No services, no network | none; `addopts = "-m 'not integration'"` in `pyproject.toml` deselects the others |
| Integration (`tests/integration/`) | `make test-integration` (`uv run pytest -m integration`), the Spark tests included | `make up`; `make spark-image` for the Spark tests | `pytestmark = pytest.mark.integration` in every module; the Spark modules also carry `spark` |
| In-image (`spark/tests/`) | `make test-spark` | `make spark-image`; no services | none; `testpaths = ["tests"]` in `pyproject.toml` keeps the host's pytest out of `spark/` |

One test, or one module:

```bash
uv run pytest tests/unit/test_changes.py
uv run pytest tests/integration/test_sync.py::test_unchanged_source_writes_nothing -m integration
```

The current counts and times are in
[measurements](measurements.md#the-spark-image-the-test-suites-and-ci).

The marker `spark` splits the integration tests in two. It is on the three modules that run Spark
jobs: `test_spark_session.py`, `test_spark_maintenance.py` and `test_spark_climate.py`.

```bash
uv run pytest -m "integration and not spark"   # needs make up; CI's job integration
uv run pytest -m "integration and spark"       # needs make up and make spark-image; CI's job spark
```

`make test-integration` runs both halves. Without the image, the Spark tests fail with a message
that names `make spark-image`. A new module that runs a Spark job (`spark_job`, `maintain`,
`climate`) carries both markers: `pytestmark = [pytest.mark.integration, pytest.mark.spark]`.
Without `spark`, CI's job `integration` runs it, and that job builds no image.

- `tests/conftest.py` parses the dbt project (`prepare`) when the session starts, so no test runs
  against a stale `manifest.json`.
- No test reads NOAA. CI's jobs `integration` and `spark` set `GHCN_SOURCE_ROOT=/nonexistent`, so
  a test that used the default source would fail.
- No test writes to the main warehouse. `test_services.py` reads its storage profile and runs
  `make up`, which finds it already there.
- Warnings from inside `dagster`, `dagster_dbt` and `sqlglot` are expected.
- **Test first.** Write the test, watch it fail, then write the code.

### The in-image tests

`make test-spark` runs `python3 -m pytest -p no:cacheprovider /opt/mini-lakehouse/spark/tests`
in a container of the service `spark`, so on the image's Python 3.10 and pytest 9.2.0. `spark/` is
mounted read-only, so pytest keeps no cache. These tests cover the job scripts' pure functions on
a few rows built in the test, with no catalog and no service.

- `spark/tests/conftest.py` puts `/opt/mini-lakehouse/spark/jobs` on `sys.path`, so a test
  imports a job module by name (`import session`), as the jobs import each other.
- The session-scoped fixture `spark` is a local session: `local[1]`, one shuffle partition, UTC,
  no UI, no catalog. A test that needs no session does not ask for it: `test_maintenance.py`
  tests the maintenance job's guards against deleting without `--apply` with a stand-in that
  records the SQL it is given.
- Write the jobs and these tests for Python 3.10: no `datetime.UTC`, `tomllib` or `except*`,
  which came in 3.11.

### The fixture

`tests/support/ghcn_fixture.py` writes a source in NOAA's layout into `tmp_path`:
`parquet/by_year/YEAR=<y>/ELEMENT=<e>/part_0.snappy.parquet` with NOAA's seven in-file columns
(`ID`, `DATE`, `DATA_VALUE`, `M_FLAG`, `Q_FLAG`, `S_FLAG`, `OBS_TIME`; `ELEMENT` and `YEAR` exist only
in the path), and copies the trimmed real reference files from `tests/fixtures/ghcn/`: 5 stations,
3 countries, 3 states. The element list is the committed `reference/ghcn_elements.csv`.

`BASE` and `CHANGED_2025` define every expected count. Station A is `ACW00011604`, B is
`AE000041196`:

| Data | Rows |
|---|---|
| `BASE[2024]` | 6: A's TMAX, TMIN and PRCP on 2024-01-01 and TMAX on 2024-01-02; B's TMAX and TMIN on 2024-01-01, the TMIN with quality flag `G` |
| `BASE[2025]` | 4: A's TMAX on 2025-01-01; B's PRCP and SNOW on 2025-01-01; B's TAVG on 2025-01-02 |
| `CHANGED_2025` | 2025 republished: A's TMAX corrected (300 to 305), B's PRCP and SNOW withdrawn, A's TMIN on 2025-01-03 added. A sync writes 1 insert, 1 update and 2 deletions; 3 rows stay live. |
| `GAP_YEAR_ROWS` | 2020, 2 rows: with `make_source_with_gap`, the published years are 2020, 2024 and 2025 |

What the tests expect after loading `BASE` and building: 10 rows in `raw.ghcn_daily` and in
`stg_ghcn__observations` (9 pass the quality check), 5 in `fct_daily_weather` (B's 2025-01-02 has
only TAVG, so no row), 4 in `fct_station_month` and 5 in `dim_station`.

### The test warehouse

- The session fixture `test_settings` creates a warehouse `test_<8 hex>` with `create_warehouse`,
  which runs `scripts/lakekeeper_setup.sh <name>` on the host against `http://127.0.0.1:8181`, with
  the key pair read from `.env`. Its settings use that warehouse, also as the climate job's source
  and target, `max_delete_share=1.0` and a lock file of their own in a temporary folder. At the
  end of the session `purge_tables` drops every view, every table with purge and every namespace
  through the catalog, and waits until those tables' folders are empty. Then
  `reclaim(settings, apply=True)` frees the folders of tables that tests dropped with DuckDB,
  whose `DROP TABLE` asks for no purge ([operations.md](operations.md#reclaiming-dead-folders)).
  Then `delete_warehouse` deletes the warehouse: Lakekeeper refuses until it has finished every
  purge, so it tries again each second. No file stays in the bucket
  ([measurements](measurements.md#a-test-session-leaves-no-file-2026-12-08)). Empty folders can
  stay in the filer. The warehouse is the climate job's target too, and `purge_tables` refuses
  the climate warehouse, so the fixtures that call it on this warehouse pass `allow_main=True`.
- `test_reclaim.py` makes warehouses of its own (`own_settings`, `throwaway_settings`) where a
  test must see no dead folder of another test.
- The `lake` fixture drops every table with purge first (`purge_tables` without waiting), so each
  test that uses it starts empty. `con` is a connection, `src` a fixture source under `tmp_path`,
  `connect_fresh` opens new connections.
- Helpers in `tests/integration/conftest.py`: `sync_year(con, src, year, **kw)`,
  `load_raw(con, src)` (2024, 2025 and the four reference tables), `build(test_settings, *select)`
  (runs `dbt build --select ...` through `run_dbt` and asserts it succeeded),
  `wait_until(condition, timeout)` and `reset_lake(con)` (drops everything with DuckDB, so the
  files stay). `vended_connection(con, table)` opens a second DuckDB connection with the
  credentials the catalog vends for one table, and `table_files(con, table)` lists every object
  in that table's folder with it, as `s3://` URIs, so a file no metadata references counts too.
  `management(path, method, body)` for Lakekeeper's management API and `warehouse_id(name)` come
  from `mini_lakehouse.catalog` and can be imported from the conftest too.
- The fixture `spark_job` runs a job through `run_spark` against the test warehouse and returns
  its result: `spark_job("ping.py", "lake.raw.ghcn_daily")`. It takes `writes`, `catalogs`
  (default `{"lake": <the test warehouse>}`) and `read_only`. Each call starts a container and
  a Spark session.

### How the tests assert "writes nothing"

- **No snapshot.** The latest snapshot ID (`latest_snapshot_id`) or the snapshot count
  (`iceberg_snapshots`) is the same before and after: the sync tests, and the second-build tests
  of every dbt model.
- **Only these rows.** `rows_written_since` in `test_dbt_marts.py` sums `record_count` of the data
  files added to each mart after a snapshot sequence number (`iceberg_metadata`, status `ADDED`,
  content `DATA`). A tombstone counts, since the merge writes it before the post-hook deletes it.
- **Only these rows in RAW.** The sync tests pass a fixed `now=` and look for rows with that
  `_updated_at`.
- No mart row is left with `_is_deleted` true (`assert_no_tombstones`).

The same checks by hand: [dbt.md](dbt.md#checking-that-a-build-writes-nothing).

### Dagster in tests

- **End to end** (`test_end_to_end.py`): `dg.materialize` with the three resources pointed at the
  test warehouse and the fixture (`lakehouse_resources`). A range backfill is simulated with the
  run tags `dagster/asset_partition_range_start` and `dagster/asset_partition_range_end`.
- **Definitions** (`tests/unit/test_definitions.py`): asset keys and lineage, checks, partitions,
  resources, the instance's run queue (with a copy of `.dagster_home/dagster.yaml`).
- **Schedules:** `dg.build_schedule_context(scheduled_execution_time=...)` and
  `schedule.evaluate_tick(context)`.
- **Automation:** `dg.evaluate_automation_conditions` on an ephemeral instance, with
  materializations and check results reported by `instance.report_runless_asset_event`.

## CI

`.github/workflows/ci.yml` runs on every push, in three jobs. They run in parallel, each on a
runner of its own:

- **`unit`:** `uv sync`, `make lint`, `uv run python scripts/setup_driver.py` (not needed by the
  unit tests: see [Environment](#environment)), install `httpfs`, `make test`.
- **`integration`:** a 20-minute timeout and `GHCN_SOURCE_ROOT=/nonexistent`; `make setup`,
  `make up`, `uv run pytest -m "integration and not spark"`; `docker compose logs --tail 200` on
  failure; `make down` always.
- **`spark`:** the same timeout, variable and setup; after `make up`, `make spark-image`,
  `make test-spark` and `uv run pytest -m "integration and spark"`. It ends as `integration`
  does: the Compose logs on failure, `make down` always.

The Spark tests have a job of their own so that each job stays within its 20 minutes (Spark
spec, section
[13](superpowers/specs/2026-12-05-spark-second-engine-design.md#13-testing-and-ci)). Locally,
`make test-integration` still runs every integration test. The jobs' times on GitHub:
[measurements](measurements.md#the-spark-image-the-test-suites-and-ci).

`seaweedfs.localhost` resolves on GitHub's runners with no hosts entry (spec section 17).

## Lint and format

```bash
make lint                 # ruff check . and ruff format --check .
uv run ruff format .      # format
uv run ruff check --fix . # fix what ruff can
```

Line length is 100. `docs/` is excluded (`extend-exclude` in `pyproject.toml`).

## Recipes

Every recipe ends the same way: `make lint`, `make test`, `make test-integration` (and
`make test-spark` after a change in `spark/`), and the docs that describe what changed
([CLAUDE.md](../CLAUDE.md), "Keeping the docs true").

While developing, remember that every command defaults to the main warehouse. Build and sync in
the integration tests' warehouse, or in a practice warehouse as in
[EXERCISES.md](../EXERCISES.md) exercise 0.

### Add a RAW table or reference source

1. **`tables.py`:** a `TableSpec` with `name="lake.raw.<table>"`, the columns and their DuckDB
   types, the key, and `partitioned_by` if any. The sync adds the three stamp columns.
2. **`source.py`:** SQL that reads the source and returns exactly those columns, and SQL for its
   file count and size (`files_sql`). A NOAA fixed-width file is cut with `_fixed(...)`, using the
   positions from NOAA's readme; add its file name as a constant.
3. **`defs/ingestion.py`:** for an unpartitioned table synced whole,
   `raw_<table> = _reference_asset(SPEC, source_sql, files_sql, description)`. It gets the retry
   policy and both blocking checks. A partitioned table needs an asset of its own, like
   `raw_ghcn_daily`.
4. **Schedule it:** add the asset to `raw_reference_job` in `defs/automation.py`, and to the
   second `dg launch` of the `load` target in the `Makefile`.
5. **dbt:** add the table under the `raw` source in `dbt_project/models/staging/_ghcn__sources.yml`,
   so the dbt models that read it connect to the Python asset `raw/<table>`. Then a staging model
   ([Add or change a dbt model](#add-or-change-a-dbt-model)).
6. **Tests:** a trimmed real file in `tests/fixtures/ghcn/` and in `REFERENCE_FILES`
   (`tests/support/ghcn_fixture.py`); a unit test of the SQL in `tests/unit/test_source.py`; the
   new key in `REFERENCE` in `tests/unit/test_definitions.py` (and the check count in
   `test_every_raw_check_is_blocking`, now 10); the new asset in `REFERENCE` in
   `tests/integration/test_end_to_end.py`; `load_raw` in `tests/integration/conftest.py`; a sync
   test for a first load and an unchanged reload.
7. **Docs:** the RAW table in [architecture.md](architecture.md#raw) and the layer table in the
   README.

### Add a column to a RAW table

1. Add it to the `TableSpec` and to the source SQL.
2. **Existing tables do not change by themselves.** `ensure_table` only creates a missing table.
   Add the column to each warehouse that has the table, under the writer lock:
   `alter table lake.raw.<table> add column <name> <type>` (as in
   [EXERCISES.md](../EXERCISES.md) exercise 4). There is no migration tool
   ([postponed](postponed.md#smaller-items)).
3. **The next sync rewrites rows.** Every non-key column is compared, so in each scope synced
   afterwards, every row whose source value is not NULL differs from the table's NULL and is
   updated (reasoning from `changes.py`; not run). Years that are not synced again keep NULL.
4. The sync's `MERGE` names its insert columns, so it keeps working while the table has a column
   the spec does not know (`test_sync.py::test_sync_still_works_after_a_column_is_added`, R16).
5. To carry the column into STAGING, add it to the model and rebuild with a full refresh
   ([dbt.md](dbt.md#adding-a-column-to-a-model)).

### Add or change a dbt model

1. Write the integration test first, in `tests/integration/test_dbt_staging.py` or
   `test_dbt_marts.py`: the first build's rows on the fixture; a second build writes nothing; a
   change writes only the expected rows (`rows_written_since`); no tombstone is left. For a new
   mart, add it to `MARTS` in `test_dbt_marts.py`.
2. Write the model by the rules in [dbt.md](dbt.md#writing-or-changing-a-model), and its tests in
   `_staging.yml` or `_marts.yml`.
3. A new model is a new asset: add its key to `test_assets_and_lineage` in
   `tests/unit/test_definitions.py`. If it reads only reference tables, the set in
   `test_a_failed_raw_check_holds_back_the_models_that_read_it` changes too.
4. A model partitioned by a post-hook that the daily refresh changes belongs in `MAINTAINED`
   (`maintenance.py`), so compaction covers it.
5. Run one model against the test warehouse through the tests (`build(test_settings, "<model>")`),
   not against `lakehouse`.
6. A change that adds a column needs a full refresh of the model and its children in every
   warehouse that has them, before the next plain build there.

### Add an element to the reference list

1. Add a line to `reference/ghcn_elements.csv`: `element,description,unit,scale`, from NOAA's
   readme. `scale` turns the stored value into `unit`.
2. Update `tests/unit/test_source.py::test_elements_sql`, which expects 10 rows.
3. The next sync of `raw/ghcn_elements` (the daily reference refresh, or `make load`) inserts it,
   and `stg_ghcn__elements` and `dim_element` each write that one row.

Removing a line marks the element deleted, and `dim_element` deletes it. With ten elements, one
removal is 10% of the live rows, above the default guard share
([Settings](operations.md#settings)): that sync needs a higher `max_delete_share` (reasoning from
`sync.py`).

The facts do not use a new element by themselves: `fct_daily_weather` counts only TMAX, TMIN, PRCP,
SNOW and SNWD. Adding one there is a model change with a new column, which
[EXERCISES.md](../EXERCISES.md) exercise 5 walks through.

### Add a Dagster asset, check or schedule

- **Where:** a module under `src/mini_lakehouse/defs/`. `definitions.py` loads every module there
  (`dg.load_from_defs_folder`); module-level assets, jobs and schedules are picked up, and
  resources come from the `@dg.definitions` function in `resources.py`.
- **Writing to the lakehouse:** take the writer lock exactly once per asset, with
  `with lakehouse.writer() as con:`. Never call `run_dbt` while holding it: it takes the lock
  itself, and the lock is not reentrant.
- **Keys:** a RAW asset's key is `[schema, table]`, the key the dbt source resolves to.
- **Checks:** declare them with `dg.AssetCheckSpec(..., blocking=True)` in `check_specs`, and
  return `dg.AssetCheckResult`s in the `MaterializeResult`. A blocking check that fails fails the
  run, and `DBT_AFTER_UPSTREAM` holds back the dbt models that read an `ingestion` asset whose
  check failed.
- **Retries:** a `dg.RetryPolicy` retries every error; raise
  `dg.Failure(description=..., allow_retries=False)` for errors a retry cannot fix.
- **Schedules:** a schedule launches its own job only, whatever `RunRequest` says (Task 10 in spec
  section 17), so two jobs on one cron need two schedules. Use `execution_timezone="UTC"`. A new
  schedule does nothing until it is switched on in the UI.
- **Tests:** `tests/unit/test_definitions.py` for keys, checks, schedules and automation;
  `dg.materialize` in an integration test for the run itself. Then `uv run dg check defs` and
  `uv run dg list defs`.

### Upgrade a pinned version

Pins: `duckdb==2.0.1`, `dbt-oss==2.0.11`, `dagster==1.13.31`, `dagster-dbt==0.29.31`. Images:
`quay.io/lakekeeper/catalog:v0.15.1`, `chrislusf/seaweedfs:4.36`, `postgres:17`,
`curlimages/curl:8.11.1`. The Python pins are in `pyproject.toml`, the images in `compose.yaml`;
the same list is in [CLAUDE.md](../CLAUDE.md), and both must match. The Spark image, Iceberg's
two jars with their checksums and pytest for the in-image tests are pinned in `spark/Dockerfile`
([The Spark image](#the-spark-image)). After changing a pin in `pyproject.toml`, `uv sync`
updates `uv.lock`. Before using a flag, config key or function option the code does not already
use, check `--help`, the docs or the installed source: several obvious ones do not exist on these
versions.

**DuckDB.** Python and dbt must run the same version (spec 6.5):

1. Change `duckdb` in `pyproject.toml`, and `VERSION` and `SHA256` in `scripts/setup_driver.py`
   (the SHA-256 of the release's `duckdb-shared-libs-linux-amd64.tar.gz`). Then `make setup`. With
   only one of them changed, `check_driver` stops every dbt run.
2. Re-derive the compaction model from the iceberg extension's source at the build the new version
   installs (`rewrite_data_files_planner.cpp`): the size band (`REWRITE_MIN_FILE_BYTES`,
   `REWRITE_MAX_FILE_BYTES` in `maintenance.py`), how older specs are grouped, whether a lone file
   can be rewritten, and the options `iceberg_rewrite_data_files` accepts
   ([postponed](postponed.md#smaller-items), the compaction check entry).
3. Check what `iceberg_files`, `iceberg_snapshots`, `iceberg_metadata` and
   `iceberg_partition_specs` return; the code and the tests read their columns.
4. Run both suites. `tests/integration/test_dbt_runtime.py::test_dbt_runs_the_same_duckdb_as_python`
   checks the version dbt really runs.

**dbt-oss.**

- Re-check each row of [dbt-oss 2.0.11 on this stack](dbt.md#dbt-oss-2011-on-this-stack). The
  tests pin the important ones: the INTEGER storage (M3), `TZ=UTC` (R20), plain `dbt` stopping at
  parse (F2), and writes-nothing for every model.
- If dbt stops loading the system driver from `ADBC_DRIVER_PATH`, spec 6.5 gives the fallback:
  pin Python to the DuckDB version dbt ships, and re-check what that version lacks.
- Never install `dbt-core`, `dbt` or an adapter next to it ([dbt.md](dbt.md#what-plain-dbt-does)).

**Dagster and dagster-dbt.** Change the two pins together; the dev group's `dagster-dg-cli` and
`dagster-webserver` are locked at the same Dagster version in `uv.lock`. dagster-dbt 0.29.31 is why
Python stays below 3.14. Re-run `tests/unit/test_definitions.py`: it covers the automation
condition, blocking checks, schedules and the run queue. Check the `dg launch` flags the Makefile
and `backfill.py` use, and how `dbt_project.py` decides to parse (`DAGSTER_IS_DEV_CLI`,
[dbt.md](dbt.md#under-dagster)).

**The images** (`compose.yaml`):

- **Lakekeeper:** one image for `lakekeeper-migrate` and `lakekeeper`.
  `test_services.py::test_catalog_is_bootstrapped` asserts the version `0.15.1`. Re-check the
  management API calls in `scripts/lakekeeper_setup.sh` and the credential-scope test.
- **SeaweedFS:** 4.36 is the release Lakekeeper's own CI used; newer ones are untested
  ([postponed](postponed.md#smaller-items)). Re-check the flags in `compose.yaml`, the IAM and STS
  configuration, and the credential-scope test.
- **Postgres:** the `pgdata` volume holds Lakekeeper's catalog. A new major version cannot use a
  data folder from an older one without an upgrade or a dump and restore (Postgres's rule; not
  tried here).
- **curl:** runs only `scripts/lakekeeper_setup.sh`.

**Spark and Iceberg** (`spark/Dockerfile`; hard rule 14 in [CLAUDE.md](../CLAUDE.md)):

1. **Pick a pair that exists.** Maven Central has `iceberg-spark-runtime-<Spark minor>_<Scala>`
   for some Spark versions only. The newest Spark image had no Iceberg runtime when 4.1.4 was
   chosen (Spark spec, section
   [6.1](superpowers/specs/2026-12-05-spark-second-engine-design.md#61-versions)).
2. **Change together** in `spark/Dockerfile`: the `FROM` tag, both jar names and URLs, and both
   SHA-256 values, each taken from the `.sha256` file Maven Central publishes next to the jar. A
   jar that does not match its value stops the build.
3. **The image's Python and py4j.** The jobs and the in-image tests are written for the image's
   Python 3.10. The `PYTHONPATH` line names the py4j zip under `/opt/spark/python/lib/`, whose
   name carries its version: check it in the new image.
4. **Re-check what the jobs rely on**, in the new versions' docs or source (rule 13): the
   procedures `expire_snapshots` and `remove_orphan_files` with `prefix_listing`, and their output
   columns; the Action API that `remove_recent_orphans` calls; `VERSION AS OF` on the `files`
   metadata table; the table properties the climate job sets (`format-version`,
   `write.merge.mode`); `DataFrame.localCheckpoint(eager, storageLevel)` and
   `pyspark.sql.functions.partitioning.years`. Spark spec, section
   [19](superpowers/specs/2026-12-05-spark-second-engine-design.md#19-changes-during-the-build),
   says why each is used.
5. **Run** `make spark-image`, `make test-spark` and
   `uv run pytest -m "integration and spark"`. The integration tests check that DuckDB still reads
   every table after Spark's maintenance, and reads Spark's tables.

Then update the version lists in [CLAUDE.md](../CLAUDE.md) and the README, and record new
measurements in [measurements.md](measurements.md) if numbers change.
