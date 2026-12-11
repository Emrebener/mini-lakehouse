# mini-lakehouse

A self-hosted data lakehouse on one machine, built on NOAA's GHCN-Daily weather observations.

- **Storage:** SeaweedFS keeps the Parquet files and the Iceberg metadata.
- **Catalog:** Lakekeeper, an Iceberg REST catalog, keeps its state in Postgres.
- **Compute:** DuckDB 2.0.1 loads and models the data from the host: a Python sync loads RAW,
  and dbt builds STAGING and MARTS. Apache Spark 4.1.4 maintains the tables and runs one batch
  job over the full history, in a container
  ([what Spark does here, and what it does not](#what-spark-does-here-and-what-it-does-not)).
- **Orchestration:** Dagster runs the sync and dbt, and the weekly compaction and maintenance.

The three services run in Docker Compose. The pipeline runs on the host with `uv`. Each Spark job
runs in a container of its own, started from the host.

The main warehouse holds 2024 to 2026: 104,208,592 observations in RAW and 34,766,636 station-days
in the daily fact. A second warehouse holds the full history in RAW: 3,260,473,317 rows from 1750
to 2026, 10.0 GB. Both were loaded from NOAA on 2026-12-02 ([measurements](docs/measurements.md)).
A third holds what Spark built from the full history on 2026-12-06: 39,185,918 station-months (one
row per station and month) and 978,101 climate normals
([measurements](docs/measurements.md#the-climate-job-over-the-full-history)).

## Why it exists

It is a portfolio project. It makes these ideas concrete, and each claim below points to a test or
a measurement:

- **An open table format (Apache Iceberg):** atomic commits, time travel, schema evolution, and
  row-level updates and deletes.
- **Storage, catalog and compute as separate parts,** with the catalog handing out short-lived
  access to storage.
- **Layered modelling:** RAW, STAGING and MARTS.
- **Incremental loading from a source that republishes whole files:** change detection,
  idempotent reruns, and deletions.
- **Orchestration:** partitions, backfills, schedules and checks.
- **Data quality tests, CI, and table maintenance.**
- **Two engines on the same tables:** DuckDB and Spark read and write the same Iceberg tables
  through one catalog.

The design, the alternatives and the reasons are in the
[design spec](docs/superpowers/specs/2026-11-30-mini-lakehouse-design.md). Its section 17 lists
what changed while it was built. Spark came later, with
[a spec of its own](docs/superpowers/specs/2026-12-05-spark-second-engine-design.md). Its section
19 lists what changed while that was built.

## Architecture

```
                 NOAA's public bucket s3://noaa-ghcn-pds (anonymous reads)
                                     │
┌────────────────────────────────────▼──────────────────────┐           ┌──────────────────────────────┐
│ Host: uv, Python 3.13                                     │  Iceberg  │ Lakekeeper 0.15.1            │
│                                                           │  REST     │ Iceberg REST catalog         │
│   Dagster ─▶ Python sync, DuckDB 2.0.1 ─▶ RAW             ├──────────▶│ on 127.0.0.1:8181            │
│          ├─▶ dbt-oss 2.0.11, DuckDB 2.0.1 ─▶ STAGING,     │◀──────────┤ state in Postgres 17         │
│          │                                   MARTS        │ table and │ holds the only storage key   │
│          └─▶ spark_runtime ◀─ make maintain, make climate │ temporary └────────▲────┬────────────────┘
│   reclaim.py ◀─ make reclaim                              │ credentials        │    │ with its own key:
│   every writer holds the lock file .lakehouse.lock        │                    │    │ STS for temporary
└────────────────────────────┬────────────────┬─────────────┘                    │    │ credentials, each
                             │                │ docker compose run               │    │ commit's metadata
                             │  ┌─────────────▼─────────────────┐                │    │ file, and the purge
     S3, with the temporary  │  │ spark: one container per job  │                │    │ of a dropped table
     credentials: data       │  │ Spark 4.1.4, Iceberg 1.12.0   ├─ Iceberg REST ─┘    │
     files, delete files     │  │ local mode, hard memory       │                     │
     and manifests, one      │  │ limit, no storage key         │                     │
     table's folder each     │  └─────────────┬─────────────────┘                     │
                             │                │ S3, with the temporary credentials    │
                             ▼                ▼                                       ▼
          ┌───────────────────────────────────────────────────────────────────────────────────┐
          │ SeaweedFS 4.36: S3 and STS on 127.0.0.1:8333, bucket "lakehouse"                  │
          │ Parquet data and delete files, Iceberg metadata                                   │
          └───────────────────────────────────────────────────────────────────────────────────┘
```

How the data flows through the layers:

```
NOAA yearly files ───sync──▶ raw.ghcn_daily ───────▶ stg_ghcn__observations ─▶ fct_daily_weather ─▶ fct_station_month
NOAA stations ───────sync──▶ raw.ghcn_stations ──┐
NOAA countries ──────sync──▶ raw.ghcn_countries ─┼─▶ stg_ghcn__stations ─────▶ dim_station
NOAA states ─────────sync──▶ raw.ghcn_states ────┘
ghcn_elements.csv ───sync──▶ raw.ghcn_elements ────▶ stg_ghcn__elements ─────▶ dim_element
            (Python and DuckDB)                       (dbt incremental merges)
```

| Layer | Written by | Tables | Holds |
|---|---|---|---|
| `raw` | The Python sync (`src/mini_lakehouse/sync.py`), one commit per year or reference table | `ghcn_daily` (partitioned by year), `ghcn_stations`, `ghcn_countries`, `ghcn_states`, `ghcn_elements` | NOAA's values as published, plus `_loaded_at`, `_updated_at` and `_deleted_at`. Rows that vanish from the source are marked, not removed. |
| `staging` | dbt (`dbt_project/models/staging/`) | `stg_ghcn__observations`, `stg_ghcn__stations`, `stg_ghcn__elements` | Renamed and typed columns, `passed_quality_check`, and `is_deleted`. Deleted rows stay, flagged. |
| `marts` | dbt (`dbt_project/models/marts/`) | `dim_station`, `dim_element`, `fct_daily_weather`, `fct_station_month` | Values in °C and mm. No deleted rows, and no values that failed NOAA's quality check. |

The element list (`reference/ghcn_elements.csv`) is hand-written from NOAA's readme: ten elements
with their units and scales.

## What Spark does here, and what it does not

DuckDB does the daily work: the sync and every dbt model. Spark 4.1.4, with Iceberg 1.12.0, does
two jobs on the same tables, through the same catalog:

- **Table maintenance** (`make maintain`, or the weekly schedule): it expires old snapshots and
  removes orphan files, the files in a table's folder that no metadata references. Before it
  deletes anything, it works out which files expiry will free. Afterwards it fails if Iceberg
  deleted another number of files than it predicted.
  Test: `tests/integration/test_spark_maintenance.py::test_maintenance_deletes_exactly_what_the_audit_predicted`.
- **The climate job** (`make climate`): it reads the full history's RAW in `lakehouse_full`,
  3,260,473,317 rows, and writes two tables to `lakehouse_climate`. `climate.station_month` has
  one row per station and month from 1750 to 2026, with `fct_station_month`'s figures.
  `climate.station_normal` has each station's monthly means over 1991 to 2020. A rerun writes
  only what changed, in one `MERGE` per table that also deletes, so these tables need no
  tombstones: rows that dbt's marts write with `_is_deleted` true and delete in a second commit
  ([docs/dbt.md](docs/dbt.md#tombstones)). Like the sync, it refuses a run that would delete
  more than 5% of a table's rows, unless told otherwise.
  Tests: `tests/integration/test_spark_climate.py::test_a_changed_year_is_followed_row_by_row`,
  `::test_an_unchanged_rerun_writes_no_snapshot` and
  `::test_a_source_that_would_empty_a_table_is_refused_unless_allowed`. No dbt model is built over the full
  history.

How it runs:

- **In local mode, in one container per job.** Spark's driver and its tasks share one JVM, by
  default with 2 cores and a 1 GiB heap, in a Compose container limited to 3 GiB with no swap.
  There is no cluster, no Spark Connect server and no streaming, and nothing of Spark runs
  between jobs.
- **Through a runner on the host,** `src/mini_lakehouse/spark_runtime.py`, as dbt runs through
  `dbt_runtime`. It takes the writer lock for a job that writes, refuses to write to
  `lakehouse_full`, and starts the container. A job started any other way stops before it opens
  a session.
  Tests: `tests/unit/test_spark_runtime.py::test_a_writing_job_holds_the_writer_lock_and_a_reading_one_does_not`,
  `::test_a_writing_job_refuses_a_read_only_warehouse_before_anything_runs`, and
  `spark/tests/test_session.py::test_a_job_refuses_to_start_without_the_runner`.
- **With no storage key,** like DuckDB ([Access model](#access-model)).

What it does not do: the sync, dbt and compaction stay with DuckDB, and the dbt models are not
replaced. The climate job writes `fct_station_month`'s rules once more, in PySpark, over the full
history, and is cross-checked against it.

**For the climate job, DuckDB was the faster tool on this machine.** The same two tables were also
built with DuckDB 2.0.1 over the same RAW, at the project's defaults of 3 GB and 4 threads
([measurements](docs/measurements.md#the-same-job-in-duckdb)):

| Engine and settings | Time | Result |
|---|---|---|
| Spark, 2 cores and a 1 GiB heap (the defaults) | 1 h 20 min 18 s | Both tables |
| DuckDB, one statement per year, then the normals | 5 min 20 s | The same station-months as Spark's, bit for bit |
| DuckDB, one statement for all years | Failed after 1 min 4 s | Out of memory |

DuckDB wrote its result to Parquet files on the host, and Spark created the two Iceberg tables.
So DuckDB, year by year, was about 15 times as fast. Spark was not tuned: no other number of
cores, heap size or number of shuffle partitions was tried, and where its 80 minutes go was not
measured. The Spark spec expected DuckDB to be faster on one machine
([section 9.5](docs/superpowers/specs/2026-12-05-spark-second-engine-design.md#95-the-same-aggregation-in-duckdb)).

**What the climate job costs**
([measurements](docs/measurements.md#the-climate-job-over-the-full-history)): about 80 minutes, and
Spark's working files (shuffle and checkpoint data) on the host's disk while it runs: highest sample
57.9 GB, taken every 20 seconds, so a peak between samples is missed. They are removed with the
container. The container's highest memory sample was 2.036 GiB. A rerun with nothing changed takes
as long, 1 h 23 min 7 s, and writes nothing. The image is 2,427,491,004 bytes
([measurements](docs/measurements.md#the-spark-image-the-test-suites-and-ci)).

**Why Spark is here anyway:**

- **Maintenance.** DuckDB 2.0.1 deletes no file. Its expiry removes snapshots from the metadata
  and leaves their files ([measurements](docs/measurements.md#snapshot-expiry)), and its
  `DROP TABLE` leaves the table's folder
  (`tests/integration/test_reclaim.py::test_duckdbs_drop_asks_for_no_purge_and_the_catalogs_does`).
  Lakekeeper's own expiry and orphan removal are in its paid edition (read in its docs). Iceberg's
  Spark procedures delete files with the table's vended credentials. That is the first reason
  Spark is in the project.
- **A second engine on the same tables.** Spark reads what DuckDB wrote, and DuckDB reads what
  Spark wrote or maintained.
  Tests: `test_spark_maintenance.py::test_duckdb_reads_the_same_rows_and_only_kept_snapshots` and
  `test_spark_climate.py::test_station_month_equals_dbts_month_fact`. On real data, Spark's
  `station_month` equals DuckDB's year-by-year result bit for bit in all 39,185,918 rows. The same
  monthly code, run over `lakehouse`'s RAW (`make climate-check`), agrees with dbt's
  `fct_station_month` there: 1,342,863 station-months compared, 0 differ, with the counts compared
  exactly and the doubles within 1e-9 relative
  ([measurements](docs/measurements.md#the-cross-check-against-dbt-on-real-data)).
- **Practice.** This is a portfolio project, and its owner wanted practice with Spark on real data
  and on tables that another engine writes.

`station_normal` is rounded on purpose. Each monthly figure is rounded to 9 decimal places before
it is averaged, so that a rerun gets the same result in any order and writes nothing. Its normals
differ from a plain average of doubles by at most 4.84e-10
([measurements](docs/measurements.md#sparks-tables-against-duckdbs)).

## Quick start

You need Linux on x86-64, Docker with Compose, [uv](https://docs.astral.sh/uv/), `openssl`, and
network access to the image registries, GitHub, DuckDB's extension repository and NOAA's bucket.
The name `seaweedfs.localhost` must resolve to loopback on the host: the catalog hands that
endpoint to every client. systemd's resolver and `nss-myhostname` resolve any name ending in
`.localhost` to loopback, and it resolved on the measured machine and on GitHub's runners with no
hosts entry. Check with `getent hosts seaweedfs.localhost`; if it prints nothing, add
`127.0.0.1 seaweedfs.localhost` to `/etc/hosts`.
The measured runs used Docker 29.9.3 with Compose 5.7.0, and about 3 GiB of memory for DuckDB next
to 2 GiB for SeaweedFS. Spark's container is limited to 3 GiB by default.

```bash
make setup   # writes .env with random secrets (once), installs the Python packages, downloads libduckdb 2.0.1
make up      # starts Postgres, Lakekeeper and SeaweedFS; creates the catalog and the `lakehouse` warehouse
make load    # 2024 to the current year from NOAA into RAW, the reference tables, then every dbt model
make dev     # the Dagster UI on http://127.0.0.1:3000
make spark-image   # optional: the Spark image, for maintenance and the climate job
```

On the measured machine, `make load` took 3 min 16 s on an empty warehouse. Run again with nothing
changed at NOAA, it took 3 min 37 s and wrote nothing: no new snapshot in any of the 12 tables
([measurements](docs/measurements.md#a-second-run-with-nothing-changed-make-load-again)).

**Daily runs.** In the UI, switch on the schedules `daily_refresh` and `daily_reference_refresh`
and the sensor `default_automation_condition_sensor`. At 12:00 UTC they sync the previous and the
current year and the reference tables, and then the sensor starts the dbt build. Switch on
`weekly_compaction` too for compaction on Sundays at 03:00 UTC, and `weekly_spark_maintenance` for
snapshot expiry and orphan-file removal at 04:00 UTC. The last one needs the Spark image, and it
deletes: a snapshot past the retention cannot be read again
([Known limitations](#known-limitations)). All of this runs only while `make dev` is running.

**Look at the data** from Python, with the same connection the pipeline uses:

```bash
uv run python -c "
from mini_lakehouse.lakehouse import connect
from mini_lakehouse.settings import Settings
con = connect(Settings.from_env())
print(con.sql(\"select month_start, avg_tmax_c, avg_tmin_c, total_prcp_mm from lake.marts.fct_station_month where station_id = 'USW00094728' order by month_start desc limit 3\"))
print(con.sql('select sequence_number, snapshot_id, timestamp_ms from iceberg_snapshots(lake.raw.ghcn_daily)'))
"
```

`USW00094728` is New York's Central Park. Any snapshot ID from the second query can be read with
`select ... from lake.raw.ghcn_daily at (version => <snapshot_id>)`.

## How one change travels from NOAA to a mart

NOAA rewrites every yearly file every day, so a file's date says nothing about what changed. The
sync compares rows instead.

**A real change.** NOAA's 2025 files as of 2026-11-30 (a copy kept from the design spike) were
compared with the same files on 2026-12-02, using the sync's own change-set code. Three of
36,355,786 rows differed ([measured](docs/measurements.md#one-real-day-of-changes-2025-as-republished-on-2026-12-01)):

| Station | Day | Element | 2026-11-30 | 2026-12-02 |
|---|---|---|---|---|
| USR0000ABNT | 2025-12-19 | TMAX | -21.7 °C | -21.7 °C, quality flag `S`: "failed spatial consistency check" |
| USW00023271 | 2025-06-01 | PRCP | 0 mm | gone |
| USW00023271 | 2025-06-01 | SNOW | 0 mm | gone |

**What the daily refresh does with it.** The main warehouse was loaded from the files of
2026-12-02, so it holds the end state below, but it never applied this change as an increment.
The tests run both kinds of change on the fixture as increments: a value that newly fails the
quality check while its station-day keeps the other values, and two withdrawn rows that were a
station-day's only ones. Each step names the test that runs it.

1. **The sync writes RAW.** It validates the year's source first: the files exist, every key
   column is present and not null, the keys are unique, and every date falls in 2025. Then it
   compares the source with the table's 2025 rows on station, day and element: 0 new, 1 changed,
   2 gone. The guard passes,
   since 2 of 36,355,786 rows is far below its 5% limit. One `MERGE` writes the three rows in one
   commit. The TMAX row gets the flag and a new `_updated_at`; the two others get `_deleted_at`
   and stay in the table. No other row is rewritten.
   Tests: `tests/integration/test_sync.py::test_changed_source_writes_only_the_differences` (one
   snapshot, exactly the expected rows) and `::test_guard_stops_a_truncated_source`.
2. **`stg_ghcn__observations`** reads the RAW rows whose `_updated_at` is newer than its own
   newest: these three. It merges them. The TMAX row now has `passed_quality_check` false, and
   the PRCP and SNOW rows have `is_deleted` true.
   Tests: `tests/integration/test_dbt_marts.py::test_a_value_that_newly_fails_the_quality_check_leaves_the_marts`
   (the flag) and `tests/integration/test_dbt_staging.py::test_changes_and_deletions_arrive` (the
   withdrawn rows).
3. **`fct_daily_weather`** finds the station-days touched since its own watermark, two here, and
   recomputes each one from all its observations. USR0000ABNT on 2025-12-19 keeps its row, with
   `tmax_c` now NULL and `tmin_c` -26.1. USW00023271 on 2025-06-01 has no valid observation left.
   dbt's merge cannot delete, so the model writes that row with `_is_deleted` true, and a post-hook
   deletes it.
   Tests: `test_dbt_marts.py::test_a_value_that_newly_fails_the_quality_check_leaves_the_marts`
   (a row kept with one value gone) and `::test_marts_follow_changes_and_deletions` (a station-day
   deleted). Both also count the rows each mart wrote.
4. **`fct_station_month`** recomputes every station-month from the daily fact and writes only the
   rows that differ. December 2025 of USR0000ABNT: `avg_tmax_c` goes from -7.483 (rounded) to
   -6.975, and `days_with_tmax` from 29 to 28. June 2025 of USW00023271 had no other day, so it is
   deleted the same way. Same two tests: one month with a day's value gone (`days_with_tmin` 0,
   `avg_tmin_c` NULL), one month deleted.
5. **`dim_station` and `dim_element`** find no difference and write nothing. Same two tests.
6. **The next run** with nothing new writes nothing at all.
   Tests: `test_sync.py::test_unchanged_source_writes_nothing`,
   `test_dbt_marts.py::test_second_build_without_changes_writes_no_rows` and
   `::test_a_build_after_a_deletion_only_change_writes_nothing_again`. On real data: the second
   `make load` above.

The table as it was before a change stays readable by snapshot ID
(`tests/integration/test_table_format.py::test_old_version_stays_readable`), until maintenance
expires that snapshot ([Known limitations](#known-limitations)).

## Access model

- **Only Lakekeeper holds a long-lived storage key,** besides SeaweedFS itself: the warehouse's
  storage credential, which `scripts/lakekeeper_setup.sh` registers once from `.env`. Lakekeeper
  uses it to ask SeaweedFS's STS for credentials, to write each commit's metadata file (an
  expiry, which writes no file from DuckDB's side, still added one:
  [measurements](docs/measurements.md#checks-made-while-writing-the-docs)), and to delete the
  folder of a table dropped with purge. The same script registers every other warehouse with
  that key: `make warehouse NAME=...` runs it in Compose, and the integration tests' helper
  `create_warehouse` (`tests/integration/conftest.py`) runs it on the host with the key read from
  `.env`, for their throwaway warehouses. No engine is given the key.
- **DuckDB attaches with no storage settings at all,** in the sync (`lakehouse.connect`,
  `AUTHORIZATION_TYPE 'none'`) and in dbt (`dbt_project/catalogs.yml`, `VENDED_CREDENTIALS`).
  When it loads a table, Lakekeeper asks SeaweedFS's STS for temporary credentials and returns
  them with the table. Each token is valid for one hour from when it was issued (`tokenDuration`
  in `compose.yaml`). The catalog reuses tokens, though: on 2026-12-02, a table load at 07:16 UTC
  got a token issued at 06:49:46 UTC, with 33.7 minutes left
  ([measurements](docs/measurements.md#vended-credentials)).
- **Spark attaches the same way.** The runner gives it the catalog's address, the warehouse, and the
  header that asks for vended credentials, and no storage setting (`spark_runtime.catalog_conf`).
  The Compose service gets no variable from `.env` and publishes no port. Both runs of the climate
  job took about 80 minutes, longer than a token lives, with no storage error
  ([measurements](docs/measurements.md#the-climate-job-over-the-full-history)). That Iceberg
  refreshes the credentials was shown on its own in the spike (Spark spec, section
  [6.8](docs/superpowers/specs/2026-12-05-spark-second-engine-design.md#68-credentials-that-expire-running-cost-and-the-batch-job)).
  Tests: `tests/unit/test_spark_runtime.py::test_no_storage_key_anywhere_in_the_command`,
  `tests/integration/test_spark_session.py::test_spark_reads_what_duckdb_wrote_with_no_storage_key`
  and `::test_the_spark_service_gets_no_secret_and_publishes_no_port`.
- **Those credentials cover one table's folder.** Credentials vended for table A read A's file
  and can write into A's folder. Reading or writing table B's files is refused.
  Test: `tests/integration/test_lakehouse.py::test_credentials_are_scoped_to_one_table`.
- **No secret is committed.** `make setup` generates them into a git-ignored `.env` (mode 600) and
  keeps an existing one: `tests/unit/test_setup_env.py::test_setup_env_keeps_existing_secrets`.
  Compose renders SeaweedFS's IAM file from `.env`.
- **The catalog itself is unauthenticated.** Anything that can reach port 8181 can load any table,
  get credentials for it, and create or delete warehouses; the integration tests do exactly that
  to make their throwaway warehouses. So every published port binds to `127.0.0.1` and `::1`
  only (`tests/integration/test_services.py::test_ports_bind_to_loopback_only`), and Postgres is
  not published at all. Any process or user on the machine itself can still reach it.
  Authentication needs an identity provider and is [postponed](docs/postponed.md).

## Design decisions and the numbers behind them

The spike numbers come from the design spec (sections 4, 6.8 and 15): 2025 alone, from a local
copy, with 6 threads. The build numbers come from [docs/measurements.md](docs/measurements.md), on real
data on 2026-12-02 (Spark's on 2026-12-06), on a busy desktop machine.

| Decision | Why | The numbers | Evidence |
|---|---|---|---|
| **Merge rows, don't replace years.** The sync writes only the rows that are new, changed or gone. | Replacing a year writes a full copy of it on every run, and each old copy stays in the store until maintenance expires the snapshots that use it. | Spike, 2025: replacing the year took 23 s and added 270 MB every run. A merge of the unchanged year wrote nothing (48 s); about 200,000 changed rows wrote 2.3 MB (42 s). Build: the second `make load` wrote no snapshot; one real day changed 3 rows of 2025. | spec 4.3, 6.8; `test_sync.py::test_unchanged_source_writes_nothing` |
| **Compute the change set first, then one `MERGE`.** | `MERGE` cannot report what it did on Iceberg. A separate change set gives exact counts, lets the guard run before any write, and is plain SQL that unit tests can check. | Spike: the change set took 15 to 17 s for 36.4M rows, and applying 195,632 changes 1.7 s; one `MERGE` took 42 s. Build: syncing the unchanged 2025 took 40 s. | spec 15; `tests/unit/test_changes.py` |
| **Mark deleted rows; drop them only in MARTS.** | NOAA does withdraw rows. A row removed from RAW would leave nothing for the models downstream to notice. | One real day withdrew 2 rows of 2025. | `test_dbt_marts.py::test_marts_follow_changes_and_deletions` |
| **A guard on deletions:** stop if more than 5% of a year's live rows (or a reference table's) would be marked deleted. The climate job stops the same way before a `MERGE` that would delete more than 5% of a table's rows. | A truncated source file must not empty a table. In the climate job, a wrong source warehouse would also replace one table's rows with another warehouse's. | The real day: 2 of 36,355,786. | `test_sync.py::test_guard_stops_a_truncated_source`, `test_spark_climate.py::test_a_source_that_would_empty_a_table_is_refused_unless_allowed` |
| **Vended credentials, so SeaweedFS rather than Garage.** | Garage has no STS, so every engine would hold a long-lived key to the whole bucket. | SeaweedFS used up to 2.0 GiB in the default load and 2,385 MiB (2.3 GiB) in the full-history load; Garage used 7 to 28 MiB in the spike. | spec 4.2; `test_lakehouse.py::test_credentials_are_scoped_to_one_table` |
| **DuckDB 2.0.1 in dbt too,** loaded through an ADBC driver manifest. | dbt-oss brings its own DuckDB 1.5.4. When 1.5.4 updates or deletes rows, it writes delete manifests that DuckDB 2.0.1 refuses to read. | Run in the spike: 2.0.1 rejected the whole table. | spec 6.5; `test_dbt_runtime.py::test_dbt_runs_the_same_duckdb_as_python` |
| **Every dbt model is an incremental merge that selects only the rows it must write.** No `table` or `view` models. | dbt rebuilds a `table` with DROP, CREATE and INSERT: not atomic, and the history is lost. A `view` fails on this catalog. dbt's merge updates every row it matches. | First build: 1 min 27 s for 7 models and 25 tests. Second build with nothing to do: 30.8 s, and no snapshot. | spec 6.6; `test_dbt_marts.py::test_second_build_without_changes_writes_no_rows` |
| **RAW partitioned by year.** | NOAA publishes by year, and a sync covers one year in one commit. | 2024, 2025 and 2026 loaded in 28, 26 and 21 s. The full history is 265 year partitions. | measurements; `test_table_format.py::test_daily_table_is_partitioned_by_year_of_obs_date` |
| **DuckDB at a 3GB memory limit and 4 threads,** in Python and in dbt. | Each thread holds memory that cannot spill to disk. | dbt's `unique` test on `fct_daily_weather` (34.8M keys) at 3GB: 6 threads ran out of memory in 3 of 4 runs, 4 threads passed 4 of 4. | measurements; `test_dbt_runtime.py::test_dbt_uses_the_configured_threads_and_memory_limit` |
| **One writer at a time.** | The dbt models read RAW past a timestamp watermark. Overlapping writers could commit an older stamp after a newer one was read, and those rows would be skipped. | Reasoning, not measured. Every writing path takes a lock file on the host, and Dagster runs one run at a time. | spec 8.6; `tests/unit/test_writer_lock.py`, `test_definitions.py::test_instance_allows_one_run_at_a_time` |
| **Compact a partition only when its deletes or small files cost reads:** 10% of its rows deleted, 100 delete files, or more than 100 small files to merge. | Every rewrite writes a new copy of what it rewrites, and the replaced files stay until maintenance expires the snapshots that use them. DuckDB's rewrite cannot be limited to the partition that needs it. | The one-time rewrite of two tables into year partitions added 847,142,452 bytes. A round over the two years the daily refresh changes would copy 786,607,728 bytes (computed from file sizes, see [Known limitations](#known-limitations)). | measurements; `tests/unit/test_maintenance.py`, `tests/integration/test_maintenance.py` |
| **The full history in its own warehouse.** `make warehouse NAME=lakehouse_full`, then `make backfill-all WAREHOUSE=lakehouse_full`; the command refuses the main warehouse without `ARGS=--into-main`, and a second warehouse's runs go to a Dagster instance of its own (`.dagster_homes/<name>`). | dbt reads all of RAW. In the main warehouse, the next build would merge 31 times the default rows, the slow path, and STAGING and MARTS are promised for the default years only. | 3,260,473,317 rows, 10.0 GB, loaded in 48 min, in two runs launched by hand over the two ranges that `make backfill-all` plans, before these commands existed. The command itself ran end to end only on test data. | measurements; `tests/integration/test_backfill.py`, `tests/unit/test_backfill.py` |
| **Spark for snapshot expiry and orphan files,** with an audit first that predicts which data and delete files expiry will free. With `--apply`, the job fails if Iceberg deleted another number of files. | DuckDB 2.0.1's expiry removes snapshots and deletes no file, and Lakekeeper's own maintenance is in its paid edition. Iceberg's Spark procedures delete files with the table's vended credentials. | A practice warehouse with 2024 to 2026, after `make compact ARGS=--all`, with a cutoff of now and one snapshot kept (the largest possible effect): the audit predicted 6 files and 1,227,868,813 bytes, and the applied run freed exactly those. The folder went from 2,477,084,507 to 1,249,185,466 bytes. DuckDB then read all 12 tables, and the whole load, run again, wrote no snapshot. On `lakehouse`, a one-off expiry of two tables freed exactly the 2 files, 839,567,050 bytes, that its audit predicted. | measurements; `test_spark_maintenance.py::test_maintenance_deletes_exactly_what_the_audit_predicted`, `::test_an_unchanged_pipeline_run_still_writes_nothing` |
| **Reclaim the folders of dropped tables through the catalog,** in plain Python, with no storage key. | DuckDB's `DROP TABLE` asks the catalog for no purge, so the folder stays. Lakekeeper deletes a dropped table's folder when the drop asks for a purge. So the reclaim registers a dead folder's newest metadata file as a table and drops that table with purge. | Dropping the practice warehouse's 12 tables with purge (`purge_tables`, live tables) took 4 s and its folder from 1,249,185,466 bytes to 0. On `lakehouse`, the reclaim registered and purged the 11 dead folders of the first, failed load, 1,165,213,657 bytes, in 1 min 38 s; then the bucket's 120 folders of deleted warehouses, 98,125,044 bytes, in two runs: the second, over 17 of the warehouses, took about 6 seconds per table folder. | measurements; `test_reclaim.py::test_duckdbs_drop_asks_for_no_purge_and_the_catalogs_does`, `::test_a_table_dropped_by_duckdb_is_found_and_reclaimed` |
| **One batch job in Spark: monthly figures per station over the full history, and 1991 to 2020 normals,** into a warehouse of its own, `lakehouse_climate`. A rerun writes only what changed, in one `MERGE` per table. | No dbt model covers the full history. The job runs the second engine over tables that DuckDB wrote. | 3,260,473,317 rows read; 39,185,918 station-months and 978,101 normals written in 1 h 20 min 18 s. A rerun with nothing changed took 1 h 23 min 7 s and wrote nothing. | measurements; `test_spark_climate.py::test_an_unchanged_rerun_writes_no_snapshot`, `::test_a_changed_year_is_followed_row_by_row` |
| **Both engines measured on that job,** before saying which one suits it. | The Spark spec expected DuckDB to be faster on one machine, and asked for both runs (section 9.5). | DuckDB year by year: 5 min 20 s, about 15 times as fast as Spark at 2 cores and a 1 GiB heap. DuckDB in one statement ran out of memory at 3 GB. Spark was not tuned. | measurements |
| **Spark in local mode, one container per job, with a hard memory limit,** started by a runner on the host that takes the writer lock for a job that writes. | No Java on the host. A hard limit kills a runaway job, not the desktop. The lock keeps Spark from writing next to the sync or dbt. | The climate job's container: highest sample 2.036 GiB, under its 3 GiB limit. | measurements; `test_spark_runtime.py::test_exit_137_is_reported_as_the_memory_limit`, `::test_a_writing_job_holds_the_writer_lock_and_a_reading_one_does_not` |

Smaller decisions, each with a test:

- **The element list is a RAW table, not a dbt seed.** dbt rewrote the seed on every build, so an
  unchanged build wrote snapshots (spec section 17).
  Test: `test_dbt_staging.py::test_second_build_without_changes_writes_nothing`.
- **dbt runs with `TZ=UTC`.** dbt stores RAW's timestamps without a zone, converted in the
  process's zone, and the watermarks must not move with daylight saving time.
  Test: `test_dbt_staging.py::test_updated_at_is_utc_wall_time_whatever_the_dbt_process_zone`.
- **A source that breaks the rules writes nothing.** A year without files, a null or duplicate
  key, or a row outside its year stops the sync before any write, and the run is not retried.
  Network errors are left to the asset's retry policy.
  Tests: `test_sync.py::test_bad_source_writes_nothing`, `::test_bad_first_source_creates_nothing`,
  `test_end_to_end.py::test_a_bad_year_fails_without_retries`, and in `tests/unit/test_changes.py`,
  `test_validate_source_rejects` and `test_validate_source_lets_network_errors_through_for_a_retry`.
- **Deleting is opt-in.** `make maintain` and `make reclaim` only report. `ARGS=--apply` deletes.
  Tests: `tests/unit/test_spark_runtime.py::test_maintain_passes_the_retention_settings_and_writes_only_when_applying`,
  `tests/unit/test_reclaim.py::test_the_command_only_lists_unless_given_apply`, and
  `spark/tests/test_maintenance.py::test_the_orphan_step_lists_only_without_apply`.
- **A one-off retention on `lakehouse` needs a flag.** With `--apply` on the main warehouse,
  `--older-than`, `--keep`, `--orphans-older-than` and `--tables` are refused unless
  `--allow-main` is given too: a cutoff of now pasted into the wrong session would expire its
  snapshots for good. The weekly schedule and a plain `--apply` use the retention settings.
  Tests: `test_spark_runtime.py::test_a_one_off_retention_on_the_main_warehouse_is_refused_unless_allowed`
  and `::test_the_retention_settings_and_a_dry_run_on_the_main_warehouse_need_no_flag`.
- **`lakehouse_full` is read-only in code.** A Spark job that writes, and the reclaim, refuse the
  warehouses on `LAKEHOUSE_READ_ONLY_WAREHOUSES`, by default `lakehouse_full`.
  Tests: `test_spark_runtime.py::test_a_writing_job_refuses_a_read_only_warehouse_before_anything_runs`
  and `test_reclaim.py::test_reclaim_refuses_a_read_only_warehouse`.
- **Orphan files younger than 24 hours stay.** A file that a write in progress has not committed
  yet looks like an orphan. Iceberg's procedure refuses such a cutoff, and the job refuses it
  before it touches the first table. No command or schedule gets past that. Only the tests and
  the practice measurement did, through Python.
  Tests: `test_spark_maintenance.py::test_a_recent_orphan_cutoff_is_refused_without_the_flag` and
  `test_spark_runtime.py::test_the_cli_has_no_flag_for_recent_orphans`.
- **No empty `MERGE`.** In Spark, a `MERGE` with nothing to change still commits a snapshot, so the
  climate job counts its changes first and runs no `MERGE` when there are none (Spark spec,
  section 19). Test: `test_spark_climate.py::test_an_unchanged_rerun_writes_no_snapshot`.

## Known limitations

**What frees storage, and what does not.** DuckDB and dbt delete no file here. Spark's
maintenance and the catalog do. Both were measured on a practice warehouse, and both ran once on
`lakehouse` itself (its state is described below). Even then, disk space comes back only when
SeaweedFS vacuums its volumes.

- **Freed by Spark's maintenance** (`make maintain ARGS=--apply`, or the weekly schedule): the
  data and delete files that only expired snapshots reference, such as those a compaction
  replaced, and orphan files. On the practice warehouse, with a cutoff of now and one snapshot
  kept, the largest possible effect, the folder shrank by 1,227,899,041 bytes
  ([measurements](docs/measurements.md#maintenance-on-a-practice-warehouse)). Orphan removal has
  removed files only in the tests: on the practice warehouse it found none, and none in the two
  tables of `lakehouse` that were expired.
- **Freed by the catalog:** the folder of a table dropped with purge. `make reclaim ARGS=--apply`
  frees the folders of tables that DuckDB dropped, and
  `make reclaim ARGS="--deleted-warehouse NAME --apply"` those of a deleted warehouse, this way.
  Dropping the practice warehouse's tables with purge took its folder to 0 bytes
  ([measurements](docs/measurements.md#disk-space-the-vacuum)). The reclaim itself, which
  registers a dead folder's metadata and drops it with purge, freed `lakehouse`'s 11 dead folders
  and the bucket's 120 folders of deleted warehouses (below).
- **Disk space comes back only after a vacuum.** A delete marks bytes in a SeaweedFS volume file
  as garbage, and the file keeps its size until the volume is vacuumed. After the maintenance
  above, the disk bytes did not fall. A vacuum the owner ran by hand freed 1,259,175,535 bytes.
  SeaweedFS also vacuumed by itself, with nobody running a command: 14 minutes after a large
  delete on a practice warehouse
  ([measurements](docs/measurements.md#disk-space-the-vacuum)), and 9 minutes after the reclaim
  on `lakehouse`
  ([measurements](docs/measurements.md#the-steps-on-lakehouse-and-the-rest-of-the-bucket-2026-12-06-to-2026-12-08)).
  Whether it always does, and how soon, is not known.
- **Time travel ends at the retention.** That is the price, not a defect. By default a snapshot
  may expire once it is 7 days old, and a table always keeps its newest 5
  (`LAKEHOUSE_EXPIRE_DAYS`, `LAKEHOUSE_EXPIRE_KEEP`). An expired snapshot cannot be read again.
- **What compaction replaces stays until the retention lets go.** A round still writes a new copy
  of every partition it rewrites (next item). The old files are freed once the older snapshots
  are 7 days old and the table has 5 newer ones (reasoning from the rule).
- **Metadata files stay** until a table has more than 100. The catalog then deletes the oldest
  (read in Lakekeeper's docs, not seen here). Every commit adds one.
- **Compaction** copies what it rewrites. The one-time rewrite of two tables added 847,142,452
  bytes to the volume. What starts a round, and what one costs:
  - **What starts one:** a partition whose position-delete rows reach 10% of its data rows, or
    that holds 100 delete files, or more than 100 small data files (under 16 MiB) to merge
    (`LAKEHOUSE_COMPACT_DELETE_SHARE`, `LAKEHOUSE_COMPACT_DELETE_FILES`,
    `LAKEHOUSE_COMPACT_SMALL_FILES`). Files of an older partition spec start one too, once
    (R32). Only partitions that the rewrite will choose count.
  - **What it rewrites:** DuckDB 2.0.1's rewrite takes no partition filter. It rewrites every
    partition of the table that holds two data files under 384 MiB (or one over 921.6 MiB), not
    only the one that crossed a threshold.
  - **What one costs** (reasoning, computed from the main warehouse's file sizes on 2026-12-02,
    not a run): the daily refresh changes 2025 and 2026. Those two partitions hold 220,575,219
    bytes in `raw.ghcn_daily`, 224,249,352 in `stg_ghcn__observations` and 315,527,452 in
    `fct_daily_weather`, and `fct_station_month` is 26,255,705 bytes in one partition. A round
    over all four tables copies 786,607,728 bytes.
  - **How often** (reasoning): each day that changes a partition adds one small data file to
    it, and one delete file for each data file whose rows it changes. A day's corrections are a
    tiny share of a year's rows (3 of 36,355,786 in the measured day). So the three large tables
    should reach 100 files after about 100 days of changes: about four rounds a year, each
    copying up to 786,607,728 bytes. The previous rule (more than 5 delete files in a table)
    would have started one every week, about 41 GB a year. `fct_station_month` holds one row per
    station and month, and each day changes the current month of every station that reports, so
    its deleted share can reach 10% within weeks. A round there copies 26 MB.
- **How much a daily refresh adds** has not been measured. It writes only changed rows, and every
  commit adds metadata files.
- **What the bucket holds besides the main warehouse:**
  - **`lakehouse_full`** (the full history, 10.0 GB) is kept as the evidence for the measurement.
  - **`lakehouse_climate`**, the climate job's tables and the cross-check's, 389,620,453 bytes
    after the cross-check
    ([measurements](docs/measurements.md#the-cross-check-against-dbt-on-real-data)).
  - **No folder of a deleted warehouse any more:** the reclaim freed all 120 (next paragraph).
    The bucket then held 11,629,207,293 bytes, exactly the folders of the three warehouses. An
    integration test session leaves no file in the bucket, at most empty directories
    ([development.md](docs/development.md#the-test-warehouse);
    [measurements](docs/measurements.md#a-test-session-leaves-no-file-2026-12-08)).

**The state of `lakehouse` on 2026-12-08.** On the owner's word, it was maintained once by hand and
its dead folders were reclaimed, both on 2026-12-06; the bucket's other dead folders followed
until 2026-12-08
([measurements](docs/measurements.md#the-steps-on-lakehouse-and-the-rest-of-the-bucket-2026-12-06-to-2026-12-08)):

- **A one-off expiry** of the two tables the one-time compaction rewrote, `stg_ghcn__observations`
  and `fct_daily_weather`, keeping one snapshot each. It freed their first builds' files,
  347,927,320 and 491,639,730 bytes: exactly the 2 files its audit predicted. Their snapshots from
  before the compaction cannot be read any more. `raw.ghcn_daily` keeps its 36 snapshots, so the
  stray loads stay readable, and the other eleven tables have one snapshot each.
- **The reclaim** of its 11 dead folders, the tables of the first, failed default load, which
  DuckDB dropped: 1,165,213,657 bytes.
- **Afterwards** the folder `warehouse/` held 1,233,624,595 bytes, down from 3,238,414,451.
  DuckDB read all 12 tables, with the same row counts in RAW and in the two facts.
- **Elsewhere in the bucket,** the 120 folders of deleted warehouses, 98,125,044 bytes, were
  reclaimed too. Nobody ran a vacuum: SeaweedFS vacuumed by itself, and the disk bytes went from
  13,846,062,445 to 12,098,206,627.

The default retention has freed nothing on `lakehouse` by itself, and would free no data file there
yet. The other eleven tables have one snapshot each, and `raw.ghcn_daily`'s current snapshot
references every one of its data files (Spark spec, section
[6.9](docs/superpowers/specs/2026-12-05-spark-second-engine-design.md#69-what-expiry-would-free-in-lakehouse-today)),
so expiring its older snapshots frees no data file. It applies once the owner switches on the
weekly schedule. From then on it frees the files a later compaction replaces, once the snapshots
that still reference them are 7 days old and the table has 5 newer ones. All of this is reasoning
from the rule: maintenance with the default retention on a warehouse older than 7 days has not
been run.

Other limitations:

- **The catalog is unauthenticated,** bound to loopback only (see [Access model](#access-model)).
- **STAGING and MARTS are built and tested for 2024 to 2026 only.** The full history exists in RAW
  of the second warehouse, and no dbt build has run over it. Over the full history there are only
  Spark's monthly figures and normals
  ([What Spark does here](#what-spark-does-here-and-what-it-does-not)).
- **One writer at a time.** A second writer waits for the lock and gives up after 10 minutes.
- **The watermarks assume the host's clock never goes back.** The sync stamps `_updated_at` with
  the host's time, and the watermark models read RAW rows stamped after their newest. Rows
  stamped after the clock was set back would be skipped until a `make full-refresh`. Nothing
  checks for it.
- **Dagster runs on demand,** as `make dev`. The schedules fire only while it runs. A missed day
  needs no backfill, since each sync covers a whole year. Running `make load` while `make dev` is
  up has not been tried.
- **Storage credentials expire.** A token is valid for an hour from when it was issued, and the
  catalog handed out one that was already 26 minutes old (see [Access model](#access-model)). Two
  Spark runs of about 80 minutes outlasted their credentials with no storage error
  ([measurements](docs/measurements.md#the-climate-job-over-the-full-history)). No DuckDB run
  has: the longest took 48 minutes, year by year in separate commits. A Spark task that runs
  across the moment its credentials expire has not been tested on its own
  ([measurements](docs/measurements.md#not-measured-on-2026-12-06)).
- **The build needs memory:** about 3 GiB for DuckDB, and 2.0 to 2.3 GiB for SeaweedFS during the
  loads (3.3 GiB right after the full-history load)
  ([measurements](docs/measurements.md#memory)). A Spark job's container is limited to 3 GiB. The
  climate job's highest sample was 2.036 GiB.
- **The climate job takes about 80 minutes, and free disk for Spark's working files** (highest
  sample 57.9 GB), with the default settings, which were not tuned
  ([What Spark does here](#what-spark-does-here-and-what-it-does-not)).
- **A mart briefly shows deleted rows during a build.** The merge writes rows with `_is_deleted`
  true, and the post-hook deletes them in a second commit. A reader between the two commits would
  see them. After every build, no such row is left (asserted in `test_dbt_marts.py`).
- **A partition with a single data file keeps its delete files.** DuckDB 2.0.1's rewrite never
  rewrites a lone file. Reads still apply the deletes. The main warehouse's `raw.ghcn_daily` has
  32 such delete files, from removing two stray loads (`docs/measurements.md`).
- **Linux on x86-64 only.**

## Commands

| Command | What it does |
|---|---|
| `make setup` | Writes `.env` once with random secrets (keeps an existing one), runs `uv sync`, and downloads libduckdb 2.0.1 with its driver manifest |
| `make up` | Starts the services and waits until they are healthy, then bootstraps the catalog and creates the `lakehouse` warehouse. Safe to run twice. |
| `make down` | Stops the services. The data volumes stay. |
| `make load` | Syncs 2024 to the current year and the four reference tables into RAW, then builds every dbt model |
| `make warehouse NAME=lakehouse_full` | Creates a second warehouse, with the same settings as `lakehouse` and its own folder in the bucket (`lakehouse_full/`). Safe to run twice. |
| `make backfill YEARS=1990...1999` | Syncs a range of years into RAW, in one run. dbt builds STAGING and MARTS from all of the main warehouse's RAW, so a few years are fine there, but large ranges belong in a second warehouse: add `WAREHOUSE=lakehouse_full`. |
| `make backfill-all WAREHOUSE=lakehouse_full` | Syncs every year NOAA publishes, one run per range of consecutive years. It refuses the main warehouse unless `ARGS=--into-main` is given: the full history there would go through dbt's slow merge on the next build. `ARGS=--dry-run` prints the plan. |
| `make full-refresh` | Rebuilds every dbt model from scratch, for example after a large backfill: a first build is a plain insert, and merging is slow per row. dbt builds each model into a new table, swaps it in by renaming, and drops the old table: the model's snapshot history starts again. dbt drops the old table through DuckDB, which asks for no purge, so its folder stays in the store until `make reclaim ARGS=--apply` (reasoning from DuckDB's drop, not checked after a full refresh). Run so far only on the test fixture, not on the default years ([measurements](docs/measurements.md#dbt-build---full-refresh-on-the-test-fixture)). |
| `make compact` | Compacts the tables that have a partition past a threshold (see [Known limitations](#known-limitations)) and prints why. `ARGS=--all` compacts every maintained table. |
| `make spark-image` | Builds the Spark image `mini-lakehouse-spark` from `spark/Dockerfile`. `make setup` does not build it: the DuckDB pipeline works without it. |
| `make maintain` | Spark: prints, per table, what snapshot expiry would free and the orphan files, and changes nothing. `ARGS=--apply` expires the snapshots and removes the orphan files, under the writer lock. `ARGS="--keep 1 --tables marts.fct_daily_weather"` changes the retention for one run; with `--apply` on `lakehouse` that is refused unless `ARGS` also has `--allow-main`. |
| `make reclaim` | Lists the folders that tables dropped with DuckDB left in the warehouse's prefix, and changes nothing. `ARGS=--apply` has the catalog delete them. `ARGS=--list-deleted` lists the folders of deleted warehouses, and `ARGS="--deleted-warehouse NAME --apply"` has the catalog delete one's. |
| `make warehouse NAME=lakehouse_climate`, then `make climate` | Spark: builds `climate.station_month` and `climate.station_normal` in `lakehouse_climate` from `lakehouse_full`'s RAW, which it only reads, writing only what changed. About 80 minutes. `ARGS=--explain` also prints Spark's plan of the monthly query. A run that would delete more than `LAKEHOUSE_MAX_DELETE_SHARE` (5%) of a table's rows is refused unless `ARGS=--allow-mass-delete`. |
| `make climate-check` | Spark's monthly figures from `lakehouse`'s RAW (only read) into `lakehouse_climate`, compared with dbt's `fct_station_month`. Exits 1 if any station-month differs. Takes `ARGS=--allow-mass-delete` as `make climate` does. |
| `uv run python -m mini_lakehouse.dbt_runtime <dbt args>` | Runs dbt, e.g. `build --select stg_ghcn__stations`: with DuckDB 2.0.1, in UTC, under the writer lock. Plain `dbt` stops at parse with a message saying to use this. |
| `make dev` | The Dagster UI, with the run history in `.dagster_home` |
| `make lint` | `ruff check` and `ruff format --check` |
| `make test` | Unit tests, offline |
| `make test-spark` | The Spark jobs' tests, inside the image, with no services |
| `make test-integration` | Integration tests, against the running services. The Spark tests among them need the image too. |

## Tests and CI

- **Unit tests** need no services and no network, once DuckDB's `httpfs` extension is in its
  extension cache: one test installs it, so a first run on a fresh machine downloads it (CI
  installs it in a step before the tests).
- **In-image tests** (`make test-spark`) run the Spark jobs' pure functions inside the image, on
  its Python 3.10. They need no services.
- **Integration tests** need the Compose services, and those marked `spark` also need the image
  (`make spark-image`). They run in a throwaway warehouse `test_<hex>` that the session creates
  and deletes, on a fixture in NOAA's layout: two stations with observations, two years, and
  trimmed real reference files. They never read NOAA. At the end of the session the catalog
  purges every table, and no file is left in the bucket
  ([measurements](docs/measurements.md#a-test-session-leaves-no-file-2026-12-08)).
- **CI** (`.github/workflows/ci.yml`) runs them on every push, in three jobs: one runs lint and
  the unit tests; one starts the services and runs the integration tests that need no Spark; one
  builds the Spark image and runs the in-image tests and the Spark integration tests. The last two
  set `GHCN_SOURCE_ROOT=/nonexistent` so that a test reading the real source would fail.

On the measured machine: 174 unit tests in 9.18 s and 70 integration tests without Spark in
257.24 s (2026-12-11), 35 in-image tests in 31.85 s and 25 integration tests with Spark in
543.10 s, which start 22 Spark containers (2026-12-08). On GitHub, at the same commit as the
first two, the three CI jobs took 27 s, 4 min 40 s and 11 min 39 s
([measurements](docs/measurements.md#the-spark-image-the-test-suites-and-ci)).

## Documents

[docs/README.md](docs/README.md) lists every document, with what it covers and who it is for.

- [Architecture](docs/architecture.md): the services, the access model, the tables, the sync step
  by step, how changes and deletions flow, the Dagster wiring, compaction, what grows and what
  frees it, Spark's maintenance and the climate job.
- [The dbt project](docs/dbt.md): how dbt is run, every model and test, the patterns, and what
  dbt-oss 2.0.11 does differently on this stack.
- [Operations](docs/operations.md): setup, daily runs, backfills, compaction, snapshot expiry,
  reclaiming dead folders, the vacuum, the climate job, queries for looking inside, and
  troubleshooting.
- [Development](docs/development.md): the three test suites, CI, and recipes for common changes
  and upgrades, Spark's and Iceberg's included.
- [Design spec](docs/superpowers/specs/2026-11-30-mini-lakehouse-design.md) of the first version:
  goals, alternatives, verified facts, and what changed during the build.
- [Implementation plan](docs/superpowers/plans/2026-12-01-mini-lakehouse.md) of the first version.
- [Spark design spec](docs/superpowers/specs/2026-12-05-spark-second-engine-design.md): why Spark,
  the alternatives, the spike's verified facts, and (section 19) what changed during the build.
- [Spark implementation plan](docs/superpowers/plans/2026-12-05-spark-second-engine.md).
- [Measurements](docs/measurements.md): every number above except the spike's (those are in the
  design specs), with the machine and the commands.
- [Postponed work](docs/postponed.md): what the first version leaves out, what Spark has since
  settled, and what is known.
- [Exercises](EXERCISES.md): hands-on tasks on the finished lakehouse.

## Data and attribution

The weather data is NOAA's Global Historical Climatology Network Daily (GHCN-Daily), read from
NOAA's public bucket `s3://noaa-ghcn-pds` through the NOAA Open Data Dissemination program. NOAA
makes it available under the
[CC0 1.0 public domain dedication](https://creativecommons.org/publicdomain/zero/1.0/) and asks for
attribution. This project is not affiliated with or endorsed by NOAA. Its STAGING and MARTS tables
are derived data, with units converted and flagged values left out, not NOAA's original values.

NOAA's readme asks for these citations:

- Menne, M.J., I. Durre, R.S. Vose, B.E. Gleason, and T.G. Houston, 2012: An overview of the
  Global Historical Climatology Network-Daily Database. Journal of Atmospheric and Oceanic
  Technology, 29, 897-910, doi:10.1175/JTECH-D-11-00103.1.
- Menne, M.J., I. Durre, B. Korzeniewski, S. McNeill, K. Thomas, X. Yin, S. Anthony, R. Ray,
  R.S. Vose, B.E. Gleason, and T.G. Houston, 2012: Global Historical Climatology Network - Daily
  (GHCN-Daily), Version 3.35. NOAA National Climatic Data Center.
  http://doi.org/10.7289/V5D21VHZ, accessed 2026-12-02.
