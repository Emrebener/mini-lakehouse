# Architecture

How the lakehouse works: its parts, who may touch storage, the tables, how a change moves from
NOAA to a mart, and the rules that keep it consistent. For the reasons behind each choice, follow
the links to the [design spec](superpowers/specs/2026-11-30-mini-lakehouse-design.md); its section
17 lists every change made during the build, with ruling numbers (R11, R20, ...). Spark came
later, with [a spec of its own](superpowers/specs/2026-12-05-spark-second-engine-design.md) ("the
Spark spec" below), whose section 19 lists what changed while it was built. Measured numbers are
in [measurements.md](measurements.md) only.

## Components

```mermaid
flowchart LR
    noaa[("NOAA's bucket<br/>s3://noaa-ghcn-pds")]
    csv["reference/ghcn_elements.csv"]
    subgraph host["Host: uv, Python 3.13"]
        dagster["Dagster<br/>make dev, dg launch"]
        sync["Python sync<br/>DuckDB 2.0.1"]
        dbt["dbt-oss 2.0.11<br/>DuckDB 2.0.1 through<br/>an ADBC driver manifest"]
        runner["spark_runtime<br/>make maintain, make climate"]
        reclaim["reclaim<br/>make reclaim"]
    end
    subgraph compose["Docker Compose"]
        lk["Lakekeeper 0.15.1<br/>Iceberg REST catalog"]
        pg[("Postgres 17")]
        sw[("SeaweedFS 4.36<br/>S3 and STS<br/>bucket lakehouse")]
        spark["spark: one container per job<br/>Spark 4.1.4, Iceberg 1.12.0"]
    end
    noaa -- "anonymous reads" --> sync
    csv --> sync
    dagster --> sync
    dagster --> dbt
    dagster --> runner
    runner -- "docker compose run" --> spark
    sync -- "Iceberg REST" --> lk
    dbt -- "Iceberg REST" --> lk
    spark -- "Iceberg REST" --> lk
    reclaim -- "register,<br/>drop with purge" --> lk
    lk --> pg
    lk -- "STS requests, metadata files,<br/>purges of dropped tables" --> sw
    sync -- "S3 with vended credentials" --> sw
    dbt -- "S3 with vended credentials" --> sw
    spark -- "S3 with vended credentials" --> sw
```

The services run in Docker Compose (`compose.yaml`, project name `mini-lakehouse`). The pipeline
runs on the host, in the `uv` environment.

| Service | Image | What it does | Published on the host | Volume |
|---|---|---|---|---|
| `db` | `postgres:17` | Lakekeeper's state | not published | `pgdata` |
| `lakekeeper-migrate` | `quay.io/lakekeeper/catalog:v0.15.1` | One-shot: `migrate`, before Lakekeeper starts | | |
| `lakekeeper` | `quay.io/lakekeeper/catalog:v0.15.1` | `serve`: the Iceberg REST catalog at `/catalog`, the management API at `/management/v1` | `127.0.0.1:8181`, `[::1]:8181` | |
| `seaweedfs` | `chrislusf/seaweedfs:4.36` | `weed mini`: S3 and STS on port 8333, creates the bucket `lakehouse`. Its own Iceberg catalog is off (`-s3.port.iceberg=0`). Network alias `seaweedfs.localhost`. | `127.0.0.1:8333`, `[::1]:8333` | `seaweed-data` |
| `lakekeeper-setup` | `curlimages/curl:8.11.1` | One-shot: `scripts/lakekeeper_setup.sh [NAME]` bootstraps the catalog and creates a warehouse. It looks before it acts, so it is safe to run again. | | |
| `spark` | `mini-lakehouse-spark`, built from `spark/Dockerfile` (`make spark-image`) | One container per Spark job, started by `spark_runtime` with `docker compose run --rm`. Behind the profile `spark`, so `make up` never starts it. Memory limited to `LAKEHOUSE_SPARK_MEMORY`, with no swap. Mounts `spark/` read-only and gets no variable from `.env` ([development.md](development.md#the-spark-image)). | not published | none |

On the host:

- **`src/mini_lakehouse/`**: the sync, the Dagster definitions, compaction, the dbt runner, the
  Spark runner and the reclaim.
- **`dbt_project/`**: the dbt project ([dbt.md](dbt.md)).
- **`spark/`**: the Spark image's Dockerfile, the job scripts and their in-image tests. The jobs
  run in the container, not on the host.
- **`.drivers/`** (git-ignored): DuckDB's official `libduckdb.so` 2.0.1 and the ADBC driver
  manifest that makes dbt load it ([One DuckDB version](#one-duckdb-version)).
- **`.lakehouse.lock`** (git-ignored): the writer lock ([One writer at a time](#one-writer-at-a-time)).
- **`.dagster_home/`**: the Dagster instance. Only its `dagster.yaml` is committed.

### Warehouses and the bucket

Every warehouse lives in the one bucket, `lakehouse`, under its own key prefix.
`scripts/lakekeeper_setup.sh NAME` creates each with the same storage profile; only the prefix
differs.

| Warehouse | Prefix in the bucket | Created by | Holds |
|---|---|---|---|
| `lakehouse` (the main one, `MAIN_WAREHOUSE` in `settings.py`) | `warehouse/` | `make up` | The default years in RAW, STAGING and MARTS |
| `lakehouse_full` | `lakehouse_full/` | For the full-history measurement ([measurements](measurements.md#the-load)); `make warehouse NAME=lakehouse_full` creates the same | Every year NOAA publishes, in RAW only |
| `lakehouse_climate` | `lakehouse_climate/` | `make warehouse NAME=lakehouse_climate`, before the first `make climate` | The climate job's tables: `climate.station_month` and `climate.station_normal` from `lakehouse_full`'s RAW, and `climate_check.station_month` from `lakehouse`'s ([The climate job](#the-climate-job)) |
| `test_<8 hex>` | `test_<8 hex>/` | Each integration test session | Fixture data. At the end of the session its tables are dropped with purge, the folders of tables that tests dropped with DuckDB are reclaimed, and the warehouse is deleted: the catalog deletes every file, and only empty directories stay ([development.md](development.md#the-test-warehouse)). |
| Any other `NAME` | `NAME/` | `make warehouse NAME=...` | Whatever is loaded into it |

The storage profile: S3, `flavor` `s3-compat`, path-style access, endpoint and STS endpoint
`http://seaweedfs.localhost:8333`, region `local`, `sts-enabled` true, `remote-signing-enabled`
false, and a hard delete profile. Remote signing is off because Lakekeeper's docs say SeaweedFS does
not check every part of a signed request (spec [6.3](superpowers/specs/2026-11-30-mini-lakehouse-design.md#63-services)).

## Access model

Only Lakekeeper holds a long-lived storage key. No engine is given one.

- **The key.** `make setup` writes `.env` (mode 600, git-ignored) with five secrets:
  `POSTGRES_PASSWORD`, `LAKEKEEPER_PG_ENCRYPTION_KEY`, `SEAWEED_ACCESS_KEY`, `SEAWEED_SECRET_KEY`
  and `SEAWEED_STS_SIGNING_KEY`. Compose renders SeaweedFS's IAM file from `.env` (`configs:`
  in `compose.yaml`): one identity, `lakekeeper`, with the key pair; the STS settings; and the
  role `LakekeeperVendedRole`. `lakekeeper_setup.sh` registers the key pair as each warehouse's
  storage credential. Lakekeeper stores that credential encrypted with
  `LAKEKEEPER_PG_ENCRYPTION_KEY`.
- **Who else reads the key.** The `seaweedfs` container gets it as `AWS_ACCESS_KEY_ID` and
  `AWS_SECRET_ACCESS_KEY`, and the one-shot `lakekeeper-setup` container as `SEAWEED_ACCESS_KEY`
  and `SEAWEED_SECRET_KEY`, to register it. The integration tests' `create_warehouse`
  (`tests/integration/conftest.py`) reads it from `.env` on the host, for the same purpose. No
  engine is given it.
- **Engines attach with no storage settings.** The sync attaches with
  `ATTACH '<warehouse>' AS lake (TYPE iceberg, URI '<catalog URI>', AUTHORIZATION_TYPE 'none')`
  (`lakehouse.connect`). dbt attaches through `dbt_project/catalogs.yml`
  (`authorization_type: NONE`, `access_delegation_mode: VENDED_CREDENTIALS`). Spark, the third
  client, gets the catalog's address, the warehouse and the header
  `X-Iceberg-Access-Delegation: vended-credentials`, and no storage setting
  (`spark_runtime.catalog_conf`; `tests/unit/test_spark_runtime.py::test_no_storage_key_anywhere_in_the_command`,
  `tests/integration/test_spark_session.py::test_spark_reads_what_duckdb_wrote_with_no_storage_key`).
  Inside Compose it reaches the catalog as `lakekeeper:8181`.
- **Vended credentials.** When an engine loads a table, Lakekeeper asks SeaweedFS's STS for
  temporary credentials and returns them with the table. They cover that table's folder only:
  `tests/integration/test_lakehouse.py::test_credentials_are_scoped_to_one_table`. A token is
  valid for one hour from when it is issued (`tokenDuration: 1h` in `compose.yaml`), and the
  catalog reuses tokens, so a load can get one with much less time left
  ([measurements](measurements.md#vended-credentials)). Iceberg in Spark refreshes them from the
  endpoint the catalog names (Spark spec, section
  [6.8](superpowers/specs/2026-12-05-spark-second-engine-design.md#68-credentials-that-expire-running-cost-and-the-batch-job)).
  Both runs of the climate job outlasted their credentials with no storage error
  ([measurements](measurements.md#the-climate-job-over-the-full-history)). No DuckDB run has
  outlasted them ([postponed](postponed.md#runs-that-outlast-their-storage-credentials)).
- **The endpoint name.** The catalog tells clients to use `http://seaweedfs.localhost:8333`. Inside
  Compose that is the network alias; on the host, `*.localhost` must resolve to loopback, where
  port 8333 is published.
- **The catalog is unauthenticated.** Anything that can reach port 8181 can load any table, get
  credentials for it, and create or delete warehouses. So every published port binds to loopback
  only (`tests/integration/test_services.py::test_ports_bind_to_loopback_only`), and Postgres is not
  published. Authentication is
  [postponed](postponed.md#authentication-and-authorization-on-the-catalog).

## The layers

```mermaid
flowchart LR
    subgraph raw["raw: Python sync"]
        r1[ghcn_daily]
        r2[ghcn_stations]
        r3[ghcn_countries]
        r4[ghcn_states]
        r5[ghcn_elements]
    end
    subgraph staging["staging: dbt"]
        s1[stg_ghcn__observations]
        s2[stg_ghcn__stations]
        s3[stg_ghcn__elements]
    end
    subgraph marts["marts: dbt"]
        m1[fct_daily_weather]
        m2[fct_station_month]
        m3[dim_station]
        m4[dim_element]
    end
    r1 --> s1 --> m1 --> m2
    r2 --> s2
    r3 --> s2
    r4 --> s2
    s2 --> m3
    r5 --> s3 --> m4
```

All tables are Iceberg format version 2, in the catalog `lake` (the name both DuckDB and dbt
attach it as), in the namespaces `raw`, `staging` and `marts`.

| Layer | Written by | Deleted source rows |
|---|---|---|
| `raw` | The Python sync, one commit per year or reference table | Kept, with `_deleted_at` set |
| `staging` | dbt incremental merges | Kept, with `is_deleted` true |
| `marts` | dbt incremental merges | None after a build: removed by a post-hook |

### RAW

Values are stored as NOAA publishes them. Each table is defined once, as a `TableSpec` in
`src/mini_lakehouse/tables.py`, and created by the first sync (`ensure_table`).

| Table | Source | Key | Partitioned by | Source columns |
|---|---|---|---|---|
| `raw.ghcn_daily` | `<root>/parquet/by_year/YEAR=<y>/ELEMENT=<e>/*.parquet` | `station_id`, `obs_date`, `element` | `year(obs_date)` | `station_id`, `obs_date` (DATE), `element`, `data_value` (BIGINT), `m_flag`, `q_flag`, `s_flag`, `obs_time` |
| `raw.ghcn_stations` | `<root>/ghcnd-stations.txt`, fixed width | `station_id` | | `station_id`, `latitude`, `longitude`, `elevation`, `state`, `name`, `gsn_flag`, `hcn_crn_flag`, `wmo_id` |
| `raw.ghcn_countries` | `<root>/ghcnd-countries.txt`, fixed width | `code` | | `code`, `name` |
| `raw.ghcn_states` | `<root>/ghcnd-states.txt`, fixed width | `code` | | `code`, `name` |
| `raw.ghcn_elements` | `reference/ghcn_elements.csv`, committed | `element` | | `element`, `description`, `unit`, `scale` |

`<root>` is `GHCN_SOURCE_ROOT`, by default `s3://noaa-ghcn-pds`. `source.py` builds the SQL that
reads it: the date is parsed from NOAA's `yyyymmdd` text, `ELEMENT` comes from the file path, and
the fixed-width fields are cut by position, trimmed, with blanks as NULL. The element list is
hand-written from NOAA's readme and is a RAW table rather than a dbt seed (R19).

Every RAW table also has three `TIMESTAMPTZ` columns, written by the sync:

- `_loaded_at`: when the row was first inserted. Never changed afterwards.
- `_updated_at`: when the row last changed: inserted, changed, marked deleted or restored.
- `_deleted_at`: when the row was found missing from the source; NULL while it is present.

Rows are never removed from RAW by the pipeline.

### STAGING and MARTS

| Table | Unique key | Partitioned by |
|---|---|---|
| `staging.stg_ghcn__observations` | `station_id`, `obs_date`, `element` | `year(obs_date)`, set by a post-hook after the first build |
| `staging.stg_ghcn__stations` | `station_id` | |
| `staging.stg_ghcn__elements` | `element` | |
| `marts.fct_daily_weather` | `daily_weather_id` (`station_id \|\| '\|' \|\| obs_date`) | `year(obs_date)`, set by a post-hook after the first build |
| `marts.fct_station_month` | `station_month_id` (`station_id \|\| '\|' \|\| month_start`) | |
| `marts.dim_station` | `station_id` | |
| `marts.dim_element` | `element` | |

STAGING renames and types columns, adds `passed_quality_check` and `is_deleted`, and keeps NOAA's
units. MARTS convert to °C and mm and hold no deleted rows and no values that failed NOAA's
quality check. Every model's columns, inputs and tests are in [dbt.md](dbt.md#the-models).

## The sync

One routine, `sync_table` in `src/mini_lakehouse/sync.py`, makes a **scope** of a RAW table match
a source. The scope is one year of `raw.ghcn_daily`
(`obs_date BETWEEN DATE '<y>-01-01' AND DATE '<y>-12-31'`) or a whole reference table.

```mermaid
flowchart TD
    v["1. validate_source<br/>(changes.py)"] -->|SourceError| stop1["stop: nothing written"]
    v --> e["2. ensure_table:<br/>create schema and table if missing"]
    e --> q{"3. any row of the table<br/>in the scope?"}
    q -->|no| ins["INSERT the whole source:<br/>one commit"]
    q -->|yes| c["4. compute_changes:<br/>TEMP table _changes"]
    c --> g{"5. guard: deletions above<br/>max_delete_share of live rows?"}
    g -->|yes| stop2["DeleteGuardError:<br/>nothing written"]
    g -->|no| z{"6. empty change set?"}
    z -->|yes| none["nothing written,<br/>snapshot_id None"]
    z -->|no| m["7. one MERGE:<br/>one commit"]
```

1. **Validate the source.** Every key column exists; the source is not empty; no key column is
   NULL; the keys are unique; every row falls inside the scope. A failure raises `SourceError`
   with the slice's label (`year 2025`, or the table name). Missing files ("No files found") and
   unreadable files are `SourceError` too. HTTP and connection errors are not: they propagate so
   that the Dagster asset's retry policy can retry them (R24).
2. **Create the table** if it does not exist. This happens after validation, so a bad first sync
   creates nothing (R18).
3. **Fast path.** If the table has no row at all in the scope, deleted ones included, the source
   is inserted with one `INSERT`.
4. **Compute the change set** with one `FULL OUTER JOIN` of source and scope on the key, into the
   temporary table `_changes` with an `_action` per row:
   - `insert`: in the source only;
   - `update`: in both, and a compared column differs (`IS DISTINCT FROM`, so NULL to a value is a
     change and NULL to NULL is not), or the row was marked deleted;
   - `delete`: in the table only, and not already marked deleted.

   The compared columns are every source column that is not part of the key.
5. **Guard.** If the rows to mark deleted are more than `max_delete_share` of the scope's live
   rows, it raises `DeleteGuardError` and writes nothing. The share comes from
   `LAKEHOUSE_MAX_DELETE_SHARE` (default in [operations.md](operations.md#settings)).
   `allow_mass_delete=True` overrides the guard from Python; in Dagster, the `lakehouse`
   resource's `max_delete_share` or the environment variable raises the share.
6. **Nothing to do.** An empty change set writes nothing.
7. **Apply** the change set with one `MERGE` (one commit). Inserted rows get all three stamps; an
   update sets the source values, clears `_deleted_at` and sets `_updated_at`; a deletion sets
   `_deleted_at` and `_updated_at` and changes nothing else. Every stamp of one sync is the same
   moment, the host's clock in UTC. The `MERGE` names its insert columns, so it keeps working
   after a column is added to the table (R16).

It returns a `SyncResult`: inserted, updated and deleted counts, source rows, live rows after the
sync, and the snapshot ID (None when nothing was written).

What this guarantees:

- **Idempotent.** A second sync of an unchanged source writes nothing: no snapshot
  (`tests/integration/test_sync.py::test_unchanged_source_writes_nothing`).
- **Only the differences.** A changed source writes one snapshot with only the changed rows;
  rows outside the scope and unchanged rows are not rewritten
  (`::test_changed_source_writes_only_the_differences`).
- **All or nothing.** Validation and the guard run before any write, and the write is one commit.
- **Deletions are visible downstream.** A withdrawn row stays, marked, and a row that comes back is
  restored (`::test_withdrawn_row_comes_back`).

`sync_table` does not take the writer lock; its callers do. Why the change set is computed before
the `MERGE` rather than by it: spec section
[8.2](superpowers/specs/2026-11-30-mini-lakehouse-design.md#82-the-sync).

## How a change flows through the layers

Each row of this table is a kind of change NOAA makes, and what every layer does with it in the
next run. The README walks through
[one real day of changes](../README.md#how-one-change-travels-from-noaa-to-a-mart), with the test
for each step.

| NOAA... | RAW (sync) | `stg_ghcn__observations` | `fct_daily_weather` | `fct_station_month` |
|---|---|---|---|---|
| corrects a value | The row is updated; `_updated_at` moves | Merges the row: it is past the watermark | Recomputes that station-day from all its observations | Recomputes everything; writes the month that differs |
| flags a value as failing its quality check | The row is updated (`q_flag`) | `passed_quality_check` becomes false | Recomputes the station-day without that value; with no valid value left, deletes it (tombstone) | Writes the changed month; deletes a month with no day left |
| withdraws an observation | `_deleted_at` set; the row stays | `is_deleted` becomes true; the row stays | As for a flagged value | As for a flagged value |
| republishes a withdrawn observation | `_deleted_at` cleared | `is_deleted` becomes false | Recomputes the station-day, inserting it again if needed | Writes the month again |
| withdraws a station | `raw.ghcn_stations`: `_deleted_at` set | `stg_ghcn__stations` writes the station with `is_deleted` true | (unchanged) | (unchanged) |

For a withdrawn station, `dim_station` writes a tombstone and deletes the station
(`tests/integration/test_dbt_marts.py::test_a_withdrawn_station_leaves_the_dimension`).
`dim_element` follows `stg_ghcn__elements` the same way. Withdrawn countries and states still name
their stations: `stg_ghcn__stations` does not look at their `_deleted_at`
([postponed](postponed.md#smaller-items)).

How the dbt models find those rows:

- **Watermark models** (`stg_ghcn__observations`, `fct_daily_weather`) read only rows whose
  `_updated_at` is newer than the newest one they hold. `fct_daily_weather` first finds the
  station-days touched since its watermark, then recomputes each from all its observations.
- **Difference models** (the other five) compute their whole result and `except` what they
  already hold, so they write only the rows that differ.
- **Tombstones.** dbt's merge cannot delete. A mart writes each row to remove with `_is_deleted`
  true, and the post-hook `delete_tombstones()` deletes it. The merge and the delete are two
  commits: a reader between them would see the tombstones. Difference marts compare with their live
  rows only (`where not _is_deleted`), so a tombstone left by an interrupted run never deletes a
  live row (R22). `fct_daily_weather` writes a tombstone only for a station-day it holds (R11).

Details and the rules for writing a model: [dbt.md](dbt.md#patterns).

## Dagster

`src/mini_lakehouse/definitions.py` loads every module under `defs/` with
`dg.load_from_defs_folder`.

| Module | Defines |
|---|---|
| `defs/ingestion.py` | The five RAW assets and their checks; the partitions `YEARS` |
| `defs/dbt.py` | `lakehouse_dbt_assets`: every dbt model as an asset, every dbt test as an asset check |
| `defs/automation.py` | `DBT_AFTER_UPSTREAM`, the jobs `raw_daily_job` and `raw_reference_job`, the schedules `daily_refresh` and `daily_reference_refresh` |
| `defs/maintenance.py` | The op `compact_tables`, `compaction_job`, the schedule `weekly_compaction`; the op `spark_maintenance`, `spark_maintenance_job`, the schedule `weekly_spark_maintenance` |
| `defs/resources.py` | The resources `lakehouse`, `source` and `dbt` |

### Assets and lineage

| Asset | Group | Partitions | Retries | Checks |
|---|---|---|---|---|
| `raw/ghcn_daily` | `ingestion` | `YEARS`: one per year from 1750 to the current UTC year, fixed when the code location loads. `BackfillPolicy.single_run()`: a range of years is one run that syncs them in order, one commit each. | 3, from 10 s, exponential | `live_rows_match_source`, `no_duplicate_live_keys` (blocking) |
| `raw/ghcn_stations`, `raw/ghcn_countries`, `raw/ghcn_states`, `raw/ghcn_elements` | `ingestion` | none | 3, from 10 s, exponential | the same two (blocking) |
| `staging/...` and `marts/...`, the seven dbt models | `transform` | none | none | the dbt tests ([dbt.md](dbt.md#tests)) |

- **Lineage.** dbt models are keyed `[schema, name]`. The dbt source `raw`
  (`dbt_project/models/staging/_ghcn__sources.yml`) makes `raw.ghcn_daily` the asset
  `raw/ghcn_daily`, which is the key the Python asset uses (`_asset_key` in `ingestion.py`). So
  Dagster shows one graph from RAW to the marts. Renaming the source, a table or a `+schema`
  breaks it, and `tests/unit/test_definitions.py::test_assets_and_lineage`.
- **Run metadata.** Each synced year (or reference table) records `inserted`, `updated`,
  `deleted`, `source_rows`, `live_rows`, `snapshot_id`, `source_files` and `source_bytes`. A run
  over several years records each year's own numbers on its partition (R23).
- **The current year.** While NOAA has no files for the current UTC year, that year is skipped
  with a warning and the metadata `skipped`. Any other year without files fails with
  `SourceError` (R26).
- **Errors that a retry cannot fix.** In the RAW assets, `SourceError` and `DeleteGuardError`
  become `dg.Failure(allow_retries=False)`. Every other error there is retried by the retry
  policy, including some that a retry cannot fix ([postponed](postponed.md#smaller-items), M5).
  The dbt asset has no retry policy.
- **Checks.** Both RAW checks are blocking. They run once per run and pass only if every synced
  year passes, with per-year detail in their metadata. A failed check fails the run after the sync
  has committed: the rows stay, `dg launch` exits non-zero, and `make load` stops before dbt.
  dagster-dbt turns each dbt test into an asset check.

### Resources

| Key | Class | Configuration |
|---|---|---|
| `lakehouse` | `LakehouseResource` (`defs/resources.py`) | `warehouse`, `lock_path`, `max_delete_share`; any field left unset comes from the environment (`Settings.from_env`). `writer()` yields a connection while holding the writer lock. |
| `source` | `GhcnSourceResource` | `root`; unset means `GHCN_SOURCE_ROOT`, else NOAA's bucket |
| `dbt` | `DbtCliResource` (`dbt_project.dbt_resource`) | The venv's `dbt` executable and the project in `dbt_project/` |

### Schedules and automation

| Schedule | Job | Cron (UTC) | What it runs |
|---|---|---|---|
| `daily_refresh` | `raw_daily_job` | `0 12 * * *` | `raw/ghcn_daily` for the previous and the current year, in one run (the range stops at the last year the code location knows) |
| `daily_reference_refresh` | `raw_reference_job` | `0 12 * * *` | The four reference tables, in one run |
| `weekly_compaction` | `compaction_job` | `0 3 * * 0` (Sundays) | `compact_tables`: compaction where needed |
| `weekly_spark_maintenance` | `spark_maintenance_job` | `0 4 * * 0` (Sundays) | `spark_maintenance`: `maintain(apply=True)`, snapshot expiry and orphan-file removal in every table under the retention settings ([below](#snapshot-expiry-and-orphan-files)); one log line per table |

The daily refresh is two schedules on one cron because Dagster's scheduler launches a schedule's
own job only. dbt is not scheduled: each dbt asset has the automation condition
`DBT_AFTER_UPSTREAM`, evaluated by Dagster's `default_automation_condition_sensor`:

- `eager()`: run once something upstream was updated. Its `any_deps_missing` guard is removed,
  because most years of `raw/ghcn_daily` are never loaded.
- `all_deps_blocking_checks_passed()`, limited to the `ingestion` group: hold back a model whose
  RAW parent failed a blocking check in its latest run. `eager()` alone ignores blocking checks.
  `dbt build` already skips what follows a failed dbt test.

```mermaid
sequenceDiagram
    participant S as Two schedules at noon UTC
    participant Q as Run queue (one run at a time)
    participant A as Automation sensor
    S->>Q: raw_daily_job (previous and current year)
    S->>Q: raw_reference_job (four reference tables)
    Q->>Q: runs them one after the other
    A->>Q: the dbt assets whose RAW parents were updated and passed their checks
    Q->>Q: dbt build of those models
```

A dbt asset waits while a run for one of its own parents is queued or running. A sensor tick that
falls between the two RAW runs therefore splits the build in two: the observation models first,
the station and element models after. Nothing runs until both schedules and the sensor are
switched on in the UI ([operations.md](operations.md#daily-operation)).

### How the dbt asset runs dbt

`lakehouse_dbt_assets` (`defs/dbt.py`) calls `check_driver()`, takes the writer lock once, and
calls `dbt.cli(["build"], context=context)` inside `dbt_environment(settings)`, which applies
`dbt_env` to `os.environ` because `DbtCliResource.cli` has no `env` parameter. Dagster passes the
selected models to dbt, so the build runs only what was asked for. It does not call `run_dbt`,
which takes the lock itself (R10, R12). More in [dbt.md](dbt.md#how-dbt-is-run).

## One writer at a time

The watermark models read RAW rows stamped after their newest one. They are correct only if
commits land in the order of their `_updated_at` stamps. Two overlapping writers could commit an
older stamp after a newer one was read, and those rows would be skipped for good (spec
[8.6](superpowers/specs/2026-11-30-mini-lakehouse-design.md#86-one-writer-at-a-time)). So one
writer at a time is enforced twice:

- **The writer lock.** `lakehouse.writer_lock` takes an exclusive `flock` on `.lakehouse.lock`
  (`LAKEHOUSE_LOCK_PATH`). A second writer waits, polling, and raises `TimeoutError` ("Another
  writer holds ...; gave up after 600s.") after 10 minutes. The lock belongs to the open file, so
  it is **not reentrant**: a process that takes it twice waits for itself.
- **The run queue.** `.dagster_home/dagster.yaml` sets `max_concurrent_runs: 1`. `dg launch`, which
  the Makefile uses, runs in-process and skips the queue; the lock covers it.

| Takes the lock | Where |
|---|---|
| Every RAW asset, and the compaction op | `LakehouseResource.writer()` |
| The dbt asset, once around the whole build | `defs/dbt.py` |
| `run_dbt` (`python -m mini_lakehouse.dbt_runtime`, `make full-refresh`) | `dbt_runtime.py` |
| `make compact` | `maintenance.main` |
| `make reclaim ARGS=--apply`, the deleted-warehouse mode included | `reclaim.reclaim`, `reclaim.reclaim_deleted_warehouse` |
| Every Spark job that writes, whatever the warehouse: `make maintain ARGS=--apply`, the op `spark_maintenance`, `make climate`, `make climate-check` | `spark_runtime.run_spark`, around the container's whole run |

`sync_table` and `compact` do not take it: their callers do. `run_spark` takes it itself, so
nothing that holds it may call `run_spark`, `maintain` or `climate`: the op `spark_maintenance`
takes no lock itself. Reads need no lock: `make maintain` without `--apply` takes none.

The watermarks also assume the host's clock never goes back: rows stamped after the clock was set
back would sort before the watermark and be skipped until a full refresh. Nothing checks for it.

## One DuckDB version

dbt-oss 2.0.11 downloads its own DuckDB 1.5.4 driver. When 1.5.4 updates or deletes rows in an
Iceberg table, it writes a delete manifest that DuckDB 2.0.1 refuses, and 2.0.1 then cannot read
the whole table (spec
[6.5](superpowers/specs/2026-11-30-mini-lakehouse-design.md#65-two-duckdb-versions-cannot-share-tables)).
So dbt runs DuckDB 2.0.1 too, the version pinned in `pyproject.toml`:

1. `scripts/setup_driver.py` (run by `make setup`) downloads DuckDB's official
   `duckdb-shared-libs-linux-amd64.tar.gz` for version 2.0.1 from GitHub, checks its SHA-256
   against the pinned value, extracts `libduckdb.so` into `.drivers/libduckdb-2.0.1/`, and writes
   the ADBC driver manifest `.drivers/manifests/duckdb.toml`.
2. Every dbt invocation runs with `ADBC_DRIVER_PATH=.drivers/manifests`. dbt looks for a system
   driver named `duckdb` there before it falls back to its own.
3. `dbt_runtime.check_driver` runs before every `run_dbt` call and every run of the dbt asset
   (not before `prepare`'s `dbt parse`, which loads no driver). It raises `DriverMismatch` when
   the manifest is missing or broken, or when the library's `duckdb_library_version()` differs
   from the Python package's `duckdb.__version__`.

The Python version and the library version must change together: `duckdb` in `pyproject.toml`,
and `VERSION` and `SHA256` in `scripts/setup_driver.py`
([development.md](development.md#upgrade-a-pinned-version)).

## Compaction and storage growth

`src/mini_lakehouse/maintenance.py` compacts four tables (`MAINTAINED`): `raw.ghcn_daily`,
`staging.stg_ghcn__observations`, `marts.fct_daily_weather` and `marts.fct_station_month`. It
calls DuckDB's `iceberg_rewrite_data_files`, which writes new data files with the delete files
applied.

DuckDB 2.0.1's rewrite chooses files by size only and takes no partition filter. Delete files
play no part in its choice: with `min_input_files => 2`, the option `make compact` passes, it
never rewrites a partition's lone data file, and with 1 it rewrites every partition, whether or
not it has deletes (R30, R31; [measurements](measurements.md#why-a-lone-data-file-keeps-its-delete-files)).
`compaction_reasons` therefore judges each partition the rewrite can reach, by the rewrite's own
rules:

- **Grouping.** Files of the table's default partition spec are grouped by partition; the files of
  every older spec form one group.
- **Reachable.** A group is reachable when it holds at least two data files outside the rewrite's
  size band (under 75% or over 180% of its 512 MiB target, `REWRITE_MIN_FILE_BYTES` and
  `REWRITE_MAX_FILE_BYTES`), or one file over the band.
- **A reachable partition needs compaction** when its position-delete rows reach
  `LAKEHOUSE_COMPACT_DELETE_SHARE` of its data rows, when it holds `LAKEHOUSE_COMPACT_DELETE_FILES`
  delete files, or when it holds more than `LAKEHOUSE_COMPACT_SMALL_FILES` data files under
  16 MiB (and at least two, so they can be merged; R27). The defaults are in
  [operations.md](operations.md#settings). A table-wide count would start a round about every
  week under the daily refresh (F1).
- **Files of an older partition spec always count** (R32). `stg_ghcn__observations` and
  `fct_daily_weather` are partitioned by a post-hook after their first build, so that build's file
  is in spec 0. Such a table is rewritten once, every file, into the default spec
  (`rewrite_all => true, output_spec_id => <default>`). A `--full-refresh` puts it back in spec 0
  ([dbt.md](dbt.md#--full-refresh)).

`compact` passes the same size band to the rewrite (`min_input_files => 2`), then counts the files
again from `iceberg_files`, so the report says what is left, not what the rewrite claims.
`compact`, `compact_all` and `needs_compaction` take a `Thresholds`; without one they read the
thresholds from the environment.

### What grows, and what frees it

Nothing that DuckDB or dbt does here deletes a file. Two things do: Spark's maintenance
([below](#snapshot-expiry-and-orphan-files)) and the catalog.

| What grows | What adds to it | What frees it |
|---|---|---|
| Data and delete files that only old snapshots reference, and those snapshots' manifests | Compaction, which writes new data files with the deletes applied; the climate job's copy-on-write `MERGE`, which rewrites each data file that holds a changed row | Spark's expiry, once those snapshots are past the retention: `make maintain ARGS=--apply`, or `weekly_spark_maintenance`, which maintains `LAKEHOUSE_WAREHOUSE` only. In `lakehouse_climate`, only `make maintain ARGS=--apply` with `LAKEHOUSE_WAREHOUSE=lakehouse_climate` frees them. |
| Orphan files: files in a table's folder that no metadata references | DuckDB 2.0.1's `iceberg_expire_snapshots`, which removes snapshots from the metadata and deletes no file; a write that fails before its commit | Spark's orphan removal, once they are `LAKEHOUSE_ORPHAN_DAYS` old |
| The folder of a dropped table, with every file in it | DuckDB's `DROP TABLE`, which asks the catalog for no purge, and so, by reasoning, dbt's `--full-refresh`, which drops the old table through DuckDB | The catalog, when the drop asks for a purge. `make reclaim ARGS=--apply` registers such a folder's newest metadata file as a table and drops it with purge ([operations.md](operations.md#reclaiming-dead-folders)). |
| The folder of a deleted warehouse | Deleting a warehouse after DuckDB dropped its tables | The same, in a warehouse of that name made for the purpose: `make reclaim ARGS="--deleted-warehouse NAME --apply"` |
| Metadata files | Every commit, one each | The catalog deletes a table's oldest once it has more than 100 (read in Lakekeeper's docs, not seen here) |
| Disk space in SeaweedFS's volume files | Every write | A vacuum of the volume, after the deletes above ([operations.md](operations.md#disk-space-and-the-vacuum)) |

- **DuckDB's drop asks for no purge.** A table dropped with DuckDB keeps its folder, and one
  dropped through the catalog with purge is emptied
  (`tests/integration/test_reclaim.py::test_duckdbs_drop_asks_for_no_purge_and_the_catalogs_does`).
  In the spike, the catalog's audit log recorded `"purge":false` for DuckDB 2.0.1's drop (Spark
  spec, section
  [6.6](superpowers/specs/2026-12-05-spark-second-engine-design.md#66-dropped-tables-and-the-catalogs-purge)).
- **Logical bytes and disk bytes.** A delete takes the files out of the bucket at once, so the
  folder's size in the filer falls. The volume files on disk keep their size until SeaweedFS
  vacuums them. On a practice warehouse, maintenance freed exactly the files its audit predicted,
  and the disk bytes fell only after a vacuum
  ([measurements](measurements.md#maintenance-on-a-practice-warehouse)).
- **The cost of compaction** on real data:
  [measurements](measurements.md#compaction-make-compact). With the retention's defaults, a
  round's copy is freed once the older snapshots are 7 days old and the table has 5 newer ones
  (reasoning from the rule).

## Snapshot expiry and orphan files

`spark/jobs/maintenance.py` runs in the Spark container (Spark 4.1.4, Iceberg 1.12.0; spec
[8](superpowers/specs/2026-12-05-spark-second-engine-design.md#8-maintenance)), started by
`spark_runtime.maintain` (`make maintain`). For each table of the warehouse:

1. **The audit.** Before anything is deleted, DataFrame code (`spark/jobs/audit.py`) works out
   what expiry will delete. A snapshot expires when it was committed before the cutoff and is not
   among the table's newest `keep`. The job reads the `files` metadata table as of each snapshot
   (`VERSION AS OF`), so it knows which data and delete files each snapshot references. A file is
   freed when only expiring snapshots reference it: the files of the expiring snapshots, less
   those of the kept ones (a left anti join).
2. **Expiry**, only with `--apply`: Iceberg's `expire_snapshots` procedure, with the same cutoff
   and `retain_last => <keep>`. It deletes the freed files, and the manifests and manifest lists
   that only expired snapshots used. For a table where no snapshot expires it is not called: it
   would change nothing, but still read every manifest of the table (Spark spec, section
   [19](superpowers/specs/2026-12-05-spark-second-engine-design.md#19-changes-during-the-build)).
3. **Orphan files**: files in the table's folder that no metadata references, such as those
   DuckDB's own expiry cuts loose, or a file a failed write left. Iceberg's
   `remove_orphan_files` procedure lists them with `prefix_listing => true` (its default listing
   finds no file system for `s3://`), and deletes those written before the orphan cutoff when
   `--apply` is given.
4. **The check.** With `--apply`, the job fails if the procedure deleted another number of data
   and delete files than the audit predicted. It prints its result first, so a failed run keeps
   the record of what it deleted. The audit counts the newest snapshots by commit
   time; Iceberg keeps the current snapshot's newest ancestors. The two are the same while a
   table's history is a single line, as everything here writes it; the check is the net if they
   ever differ.

Both procedures use the table's vended credentials, like every other client
([Access model](#access-model)): Spark holds no storage key. On a practice warehouse with the
default years, expiry deleted exactly the files the audit predicted, and DuckDB then read every
table ([measurements](measurements.md#maintenance-on-a-practice-warehouse)). So did a one-off
expiry of two tables of `lakehouse`
([measurements](measurements.md#the-steps-on-lakehouse-and-the-rest-of-the-bucket-2026-12-06-to-2026-12-08)).

**Retention.** A snapshot may expire once it is `LAKEHOUSE_EXPIRE_DAYS` old (default 7), and a
table always keeps its newest `LAKEHOUSE_EXPIRE_KEEP` (default 5). An orphan is removed once it
is `LAKEHOUSE_ORPHAN_DAYS` old (default 3, Iceberg's own default). So the files a compaction
replaced are freed only when the older snapshots are past 7 days and the table has more than 5
(reasoning from the rule). Time travel to an expired snapshot is gone for good. So on `lakehouse`,
`maintain` refuses `--apply` with a one-off retention unless `--allow-main` is given
([operations.md](operations.md#snapshot-expiry-and-orphan-files)).

**Orphans newer than 24 hours.** A file that a write in progress has not committed yet looks
like an orphan, so Iceberg's procedure refuses a cutoff less than 24 hours old. The job refuses it
too, before it touches the first table. Only the tests and the practice measurement pass the
job's `--allow-recent-orphans` (with `--apply`): the job then calls Iceberg's Action API through
PySpark's gateway to the JVM (`remove_recent_orphans`), the route the procedure's error names.

## The climate job

`spark/jobs/climate.py` runs in the Spark container, started by `spark_runtime.climate`
(`make climate`; Spark spec,
[9](superpowers/specs/2026-12-05-spark-second-engine-design.md#9-the-batch-job)). One session
has two catalogs. It reads RAW through `source`, the warehouse `LAKEHOUSE_CLIMATE_SOURCE` names
(default `lakehouse_full`), with metrics reporting off. It writes through `lake`, the warehouse
`LAKEHOUSE_CLIMATE_WAREHOUSE` names (default `lakehouse_climate`). The runner refuses a target on
the read-only list; the source may be on it. What keeps the job from writing to `lakehouse_full`
is its own code: it only reads through `source`, and the read-only list guards only the catalogs
a job writes through. The credentials the catalog vends for a source table could write into that
table's folder (reasoning: DuckDB's, from the same kind of load-table call, write a stray file in
the tests, `vended_connection` in `tests/integration/conftest.py`), so the store does not.

| Table | One row per | Columns |
|---|---|---|
| `climate.station_month` | Station and month, over every year in the source | `fct_station_month`'s, less its surrogate key and `_is_deleted`. Partitioned by the year of `month_start`. |
| `climate.station_normal` | Station and calendar month (1 to 12) | The mean over the normal period (1991 to 2020) of that month's `avg_tmax_c`, `avg_tmin_c` and `total_prcp_mm`, and for each, the number of years that had a value. No minimum number of years. |

- **The rules are dbt's,** written once more in PySpark in `spark/jobs/weather.py`: which
  observations count, a station-day, a station-month. The sums run on exact decimals, so a rerun
  gets the same doubles whatever order the rows arrive in.
- **The normals are rounded on purpose.** Each monthly figure is cast to a decimal with 9 places
  before it is summed (`exact` in `weather.py`), so the mean too is the same in any order, and an
  unchanged rerun writes nothing. A normal therefore differs from a plain average of the doubles
  in its last digits ([measurements](measurements.md#sparks-tables-against-duckdbs)).
- **One scan of RAW.** The months are computed once and stored on the container's disk, as a
  local checkpoint. `station_normal` is computed from `station_month` as just written.
- **Only what changed is written.** The first run creates each table with the DataFrame writer.
  A later run compares the result with the table (`changes` in `weather.py`): the new rows, the
  changed rows, and the keys that are gone. The job stores this change set too, counts it, and
  applies it in one `MERGE`: `WHEN MATCHED AND s._gone THEN DELETE`, `WHEN MATCHED THEN UPDATE`,
  `WHEN NOT MATCHED AND NOT s._gone THEN INSERT`, every column named. With no change it runs no
  `MERGE`, because an empty one still commits a snapshot (Spark spec, section
  [19](superpowers/specs/2026-12-05-spark-second-engine-design.md#19-changes-during-the-build)).
  So an unchanged rerun writes nothing.
- **A guard on deletions,** as in the sync. Before each `MERGE`, the job stops if the change set
  would delete more than `LAKEHOUSE_MAX_DELETE_SHARE` (default 5%) of the rows the table holds,
  and writes nothing to that table or to a later one (`DeleteGuard` in `climate.py`). A wrong or
  truncated source must not empty a table: without the guard, a run of the job from
  `lakehouse`'s RAW into `lakehouse_climate`'s `climate` namespace would delete most of its
  station-months and all its normals (reasoning from the `MERGE`, not run).
  `--allow-mass-delete` lets a run through
  (`tests/integration/test_spark_climate.py::test_a_source_that_would_empty_a_table_is_refused_unless_allowed`).
- **No tombstones.** Spark's `MERGE` can delete, so a station-month whose observations are gone
  is deleted outright, in the same commit as the other changes. dbt's incremental merge can only
  insert and update. So the dbt difference marts write a gone row as a tombstone
  (`_is_deleted = true`), and a post-hook deletes it in a second commit
  ([dbt.md](dbt.md#tombstones)).
- **Copy-on-write and format version 2,** set on the tables when the job creates them
  (`write.merge.mode`, `format-version`). They are Iceberg 1.12.0's defaults, pinned so that a
  new default cannot change what DuckDB must read. The `MERGE` rewrites the data files that hold
  a changed row, and writes no delete file. DuckDB reads both tables.
- **The result** gives `source_rows`, the `total-records` of RAW's current snapshot, and for each
  table: whether it was created, its rows, the rows inserted, updated and deleted, and the
  snapshot written (null when nothing was). `total-records` counts every row in the data files,
  also one that a delete file removes, so after the sync has corrected rows it is more than the
  rows the job reads. With `--explain` the result also holds `plan`, the text that Spark's
  `explain()` prints for the monthly query before it runs (`explained` in `climate.py`, which
  captures it).

**The cross-check.** `python -m mini_lakehouse.climate_check` (`make climate-check`) runs the
job's monthly half over the RAW of `LAKEHOUSE_WAREHOUSE` (default `lakehouse`), into the
namespace `climate_check` of `lakehouse_climate`. Then DuckDB compares it with that warehouse's
`marts.fct_station_month`. Both come from the same RAW, so they must agree: the same
station-months, the same counts and snow totals, and averages and precipitation totals within
1e-9 relative. The averages have not been seen to differ: over the full history, Spark's
`station_month` and the same aggregation in DuckDB were equal bit for bit in every row
([measurements](measurements.md#sparks-tables-against-duckdbs)). The tolerance is kept because
neither engine promises that. `tests/integration/test_spark_climate.py` runs the same comparison
on the fixture.
