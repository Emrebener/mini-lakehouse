# Mini Lakehouse: Design Spec

- **Date:** 2026-11-30
- **Status:** Built (first version). Section 17 lists what changed during the build; the rest is
  kept as written before it, with notes where a statement stopped being true.
- **Repo:** `~/Projeler/mini-lakehouse`
- **Related:** [postponed work](../../postponed.md); the throwaway spike in `spike/` (not part of
  the repo)

## 1. Purpose

A self-hosted data lakehouse on one machine, built on NOAA's GHCN-Daily weather observations.

It exists for two reasons. It is a learning project for general data engineering concepts and the
tools around them, for a developer with years of full-stack and DevOps experience and one year in
data engineering. It is also a portfolio piece for the CV and website, so it must be built to a
standard its owner can defend in an interview. It is not a throwaway.

The orchestrator is one component, not the subject. The project must make these concepts concrete
and inspectable:

- **An open table format:** atomic commits, schema evolution, time travel, and safe row-level
  updates and deletes.
- **Separate storage, catalog and compute**, with the catalog handing out access to storage.
- **Layered modelling:** RAW, STAGING and MARTS.
- **Incremental loading** from a source that republishes whole files: change detection,
  idempotency and deletions.
- **Orchestration:** partitions, backfills, schedules and checks.
- **Data quality tests, CI and table maintenance.**

### Success criteria

1. One command brings up the lakehouse services, ready to use: object store, catalog, and a
   registered warehouse. Running it twice is safe.
2. One documented command loads the default years (2024 to 2026) from NOAA and builds STAGING and
   MARTS. Every dbt test and asset check passes.
3. A second run with an unchanged source writes nothing to RAW: no new snapshot. A changed source
   produces one snapshot that contains only the rows that changed.
4. Unit tests pass offline with `uv run pytest`. Integration tests pass against the local services
   with fixture data and no access to NOAA. CI runs both.
5. No client holds a storage key. Engines receive short-lived credentials from the catalog that
   are scoped to one table, and a test proves the scope.
6. Each table-format behaviour the project exists to show is covered by a test: a failed load
   leaves the table unchanged, an old version stays readable, a column can be added, and rows can
   be updated and deleted.
7. Dagster shows one lineage graph from the RAW assets through every dbt model, with dbt tests as
   asset checks.
8. One documented command loads the full history (1750 to 2026) into RAW. It is run once, and its
   time and size go into the README. STAGING and MARTS are built, tested and measured for the
   default years only; building them over the full history is postponed. (The command is
   `make backfill-all`, because NOAA has no files for 1751 to 1762; the history went into a
   second warehouse. Section 17, R29. As of 2026-12-02 the command has run against NOAA only as a
   dry run; the measured full history was the same two ranges launched by hand, and the command
   ran end to end only on test data. Since the final review, the command refuses the main
   warehouse without `--into-main`: `make warehouse NAME=lakehouse_full`, then
   `make backfill-all WAREHOUSE=lakehouse_full`. Section 17, F3.)

## 2. Goals, non-goals and anti-goals

**Goals:** the success criteria above, in a repository whose README explains how the parts relate
and backs each claim with a test or a measurement.

**Non-goals for the first version** (see [postponed work](../../postponed.md)):

- a dashboard or BI layer
- authentication or authorization on the catalog
- a second query engine
- snapshot expiry and orphan-file cleanup
- production concerns: TLS, high availability, multiple users, Kubernetes
- host platforms other than Linux x86-64

**Anti-goals.** Written for this spec to pin down what "defensible" means; they are a proposal,
not Emre's words. These would make the project a failure even if it runs:

- A stack that hides the mechanics, for example one service that is store and catalog at once.
- A daily run that rewrites data that did not change.
- Storage keys in client configuration.
- Tricks that cannot be explained from documentation: patched binaries, undocumented switches.
- Claims in the README that no test or measurement supports.

## 3. Constraints

- **Self-hosted.** Services run from one Docker Compose file. Every component is open source or
  free to use.
- **Workstation.** 16 cores, 14 GB RAM, of which about 5 GB is usually free. DuckDB's memory limit
  must be configurable and default to 3 GB. Published ports bind to loopback only. No container
  runs privileged.
- **The pipeline runs on the host** with `uv`, as in `weather-pipeline`. Only its dependencies run
  in containers.
- **One DuckDB version** in the pipeline and in dbt (section 6.5 explains why this is a hard rule).
- **Python 3.13**, because `dagster-dbt` 0.29.31 requires Python below 3.14.
- **Network access** is needed for NOAA's public bucket and for DuckDB's extension downloads.
  Tests must not need NOAA.
- **dbt telemetry stays off** (`DBT_SEND_ANONYMOUS_USAGE_STATS=false`,
  `DBT_DISABLE_VERSION_CHECK=true`).

## 4. Approaches considered

### 4.1 Shape of the stack

| | Approach | Trade-off |
|---|---|---|
| **A** | Object store + Lakekeeper (Iceberg REST catalog, on Postgres) + DuckDB | Storage, catalog and compute are three visible parts. Three services to run. |
| B | SeaweedFS alone, using its built-in Iceberg catalog | One container, but store and catalog become one thing, and engines still hold storage keys. |
| C | As A, with Apache Polaris as the catalog | The better-known name, but heavier to run. Its documented DuckDB setup relies on vended credentials, so it has the same needs as A. |

**Picked: A**, by Emre, because the separation is the point of the project.

### 4.2 Object store within A

Both candidates passed every check in the spike at the same speed. They differ in how engines
get access to storage.

| | Approach | Trade-off |
|---|---|---|
| Garage 2.6 | No STS, so the catalog cannot vend credentials. Every engine holds a long-lived key for the whole bucket. | Lightest (7 to 28 MiB), no warnings, and the client chooses its own endpoint. The catalog's access model is never shown. |
| **SeaweedFS 4.36, as S3 + STS only** | The catalog asks the store for temporary credentials and returns them with each table. Engines hold no storage key. | Shows the real access model, and the scope is verified. Costs 130 MiB idle and 0.5 to 1.2 GiB under load (the build measured up to 2.3 GiB during loads; section 17), an IAM file, and an endpoint name that must resolve on the host and inside Compose. |

**Picked: SeaweedFS**, by Emre, after the spike.

### 4.3 How source changes flow through the layers

NOAA rewrites every yearly file every day, so the files themselves do not say what changed.

| | Approach | Measured on 2025 (36.4M rows) | Trade-off |
|---|---|---|---|
| **1** | **Row-level merge.** Compare a year of source with the table and write only rows that are new, changed or gone. | 42 to 55 s per year. 2.3 MB written for about 200,000 changed rows. Nothing written for an unchanged year. | Most logic: change timestamps and deletion markers. Each snapshot is one day's changes. |
| 2 | **Replace whole years.** Delete the year and insert it again in one transaction. | 23 s per year. 270 MB added per replaced year, every run. | Simplest and always equal to the source. The added files cannot be reclaimed on this stack, so a daily schedule fills the disk. |
| 3 | **NOAA's daily diff files.** Apply the published inserts, updates and deletes. | Not measured; only the files' existence was confirmed. | Least work per day. A second source and format, and a missed diff means re-seeding. |

**Picked: 1**, by Emre. Option 3 is on the postponed list.

## 5. Decisions

"Emre" means decided or confirmed by him. "Design" means a call made while writing this spec; he
has not confirmed these individually, so check them while reading.

| Decision | Choice | Why | By |
|---|---|---|---|
| Repository | Fresh repo `mini-lakehouse`; `weather-pipeline` stays untouched | | Emre |
| Data | NOAA GHCN-Daily, from the public bucket `s3://noaa-ghcn-pds` | Free, anonymous, large enough to matter | Emre |
| Table format | Apache Iceberg, Parquet files | Atomic commits, schema evolution, time travel, row-level changes | Emre |
| Engine | DuckDB | | Emre |
| Layers | RAW, STAGING, MARTS | | Emre |
| Hosting | Self-hosted; dependencies in Docker Compose | | Emre |
| Stack shape | A: object store + Lakekeeper + DuckDB | Section 4.1 | Emre |
| Object store | SeaweedFS with vended credentials | Section 4.2 | Emre |
| Transformations | dbt v2, the open-source build `dbt-oss` | Iceberg support for DuckDB exists only in v2; the open-source build has it | Emre (dbt v2); Design (`dbt-oss`) |
| Scheduler | Dagster | | Emre |
| Change flow | Row-level merge | Section 4.3 | Emre |
| Scope of the first version | The concepts in section 1 and the non-goals in section 2 | | Emre |
| Anti-goals | Section 2 | To pin down what "defensible" means | Design |
| Default data | 2024 to 2026; any other range is a backfill | About 100M rows; under a minute to load, estimated from the 2025 measurements (measured on 2026-12-02: 104,208,592 rows; `make load` took 3 min 16 s, of which RAW 1 min 19 s. Section 17.) | Emre |
| Dashboard | Postponed | | Emre |
| Full history | Proven for RAW only: loaded with one command and measured once. STAGING and MARTS are proven for the default years; the rest is postponed. | Everything measured so far is one year | Emre |
| Repository hosting | A private GitHub repository `mini-lakehouse`, pushed to during the build so CI really runs. Emre makes it public when he chooses. | CI can only be proven by a real run | Emre |
| Exercises | An `EXERCISES.md` written at the end, on the finished lakehouse. Nothing is held back from the build for it. | As in `weather-pipeline` | Emre |
| DuckDB version | 2.0.1 everywhere; dbt loads DuckDB's official library through an ADBC driver manifest | Section 6.5 | Design |
| Deletions | Rows that vanish from the source are marked, not removed, in RAW and STAGING. MARTS contain no deleted rows. | A removed row leaves nothing for downstream models to notice | Design |
| Scheduled dbt models | All incremental merges, including small dimensions. No `table` and no `view` models. | dbt rebuilds a `table` with DROP, CREATE, INSERT: not atomic, and the history is lost. This changes "small dimensions are rebuilt" from the conversation. | Design |
| Marts | `dim_station`, `dim_element`, `fct_daily_weather`, `fct_station_month` | A small star schema plus one aggregate | Design |
| Reference data | Stations, countries, states (and the element list, as a RAW table: section 17, R19) | Enough for `dim_station` | Design |
| Partitioning | RAW observations by year of `obs_date` | Matches the unit NOAA publishes and the unit a sync covers | Design |
| Iceberg format version | 2 | The default, and what the spike ran on | Design |
| Daily refresh | The current and the previous year, plus reference data, at 12:00 UTC | NOAA's files carried 09:00 to 10:00 UTC timestamps on the one day checked | Design |
| Writers | One at a time, enforced by a lock file on the host | Section 8.6 | Design |
| How Dagster runs | On demand with `dg dev`, as in `weather-pipeline`; not an always-on service | Matches "dependencies in Docker Compose"; section 9 | Design |
| `fct_station_month` | Recomputed from the daily fact each run, writing only the rows that differ | A removed day leaves nothing for a watermark to find; section 8.5 | Design |
| Remote signing | Disabled on the warehouse | Lakekeeper's docs say it is unsafe on SeaweedFS | Design |
| Tooling | `uv`, `ruff`, a `Makefile`, GitHub Actions for CI | | Design |
| Host platform | Linux x86-64 only | The endpoint name and the DuckDB library are platform-specific | Design |

## 6. Verified facts

Checked on 2026-11-30. "Run" means tested in the spike on this machine. "Read" means taken from
documentation or source code and not tested.

### 6.1 Versions and licences

| Component | Version | Notes |
|---|---|---|
| duckdb (PyPI) | 2.0.1 | Released 2026-11-20. Requires Python 3.11 or newer. |
| dbt-oss (PyPI) | 2.0.11 | Apache 2.0. `dbt` 2.0.13 is the build under dbt's own licence and is not used. |
| dagster / dagster-dbt | 1.13.31 / 0.29.31 | dagster-dbt requires Python below 3.14 and no longer installs dbt-core. |
| Lakekeeper | 0.15.1 | Apache 2.0. Image `quay.io/lakekeeper/catalog:v0.15.1`. Needs Postgres 15 or newer. |
| SeaweedFS | 4.36 | Apache 2.0. Image `chrislusf/seaweedfs:4.36`, the release Lakekeeper's CI uses. |
| Postgres | 17 | |
| pyiceberg | 0.12.0 | Used only in spike probes. |

All of these were installed and run together in the spike, in one Python 3.13 environment.

### 6.2 The source

- **Layout (run):** `s3://noaa-ghcn-pds/parquet/by_year/YEAR=<year>/ELEMENT=<element>/*.parquet`,
  region `us-east-1`, anonymous access. 14,292 files, 9.6 GB, years 1750 to 2026. (On
  2026-12-02: 14,177 files and 9,459,945,082 bytes, and no files for 1751 to 1762. Section 17.)
- **Columns (run):** `ID`, `DATE` (text, `yyyymmdd`), `DATA_VALUE` (bigint), `M_FLAG`, `Q_FLAG`,
  `S_FLAG`, `OBS_TIME` (all text), plus `ELEMENT` and `YEAR` from the path.
- **Size (run):** 2025 has 36,355,786 rows in 127 files and 117 MB, with 66 elements. Recent years
  are 115 to 121 MB each. The full history is roughly 3 billion rows, estimated from file sizes.
- **Key (run):** `(ID, DATE, ELEMENT)` has no duplicates in 2025.
- **Republishing (run):** 14,282 of the 14,292 files carried that day's timestamp, including the
  year 1950. ETags are plain MD5 values. Whether they are stable for unchanged data is unknown.
- **Units (read, `readme.txt`):** PRCP in tenths of mm, SNOW and SNWD in mm, TMAX and TMIN in
  tenths of °C. A non-empty `Q_FLAG` means the value failed a quality check.
- **Reference files (read, `readme.txt`; first lines run):** fixed-width text.
  - `ghcnd-stations.txt`: ID 1-11, LATITUDE 13-20, LONGITUDE 22-30, ELEVATION 32-37 (missing is
    -999.9), STATE 39-40, NAME 42-71, GSN FLAG 73-75, HCN/CRN FLAG 77-79, WMO ID 81-85. The first
    two characters of the ID are the country code.
  - `ghcnd-countries.txt`: CODE 1-2, NAME 4-64 (219 lines).
  - `ghcnd-states.txt`: CODE 1-2, NAME 4-50 (74 lines).
- **Reading while attached (run):** DuckDB reads the public bucket anonymously in the same session
  that holds the catalog's vended credentials.

### 6.3 Services

- **Lakekeeper (run):** `migrate` then `serve`. `POST /management/v1/bootstrap` with
  `{"accept-terms-of-use": true}` returns 204; the terms are the Apache 2.0 licence. Without an
  identity provider it runs unauthenticated. `POST /management/v1/warehouse` validates the storage
  and returns 201.
- **Warehouse profile that worked (run):** `type: s3`, `flavor: s3-compat`,
  `path-style-access: true`, `sts-enabled: true`, `endpoint` and `sts-endpoint` set to the store,
  any `region`, no `sts-role-arn`, credential type `access-key`.
- **SeaweedFS (run):** `mini -dir=/data -bucket=<name> -ip.bind=0.0.0.0 -s3.config=<iam.json>
  -s3.iam.config=<iam.json> -s3.port.iceberg=0` serves S3 and STS on port 8333 and creates the
  bucket. The IAM file is the one from Lakekeeper's repository (`.github/seaweedfs-iam.json`). It
  logs a policy-parse warning at startup that had no effect on any test.
- **Endpoint name (run):** the catalog tells clients which endpoint to use. The Compose network
  alias `seaweedfs.localhost` resolves inside the network, and on this host it resolves to
  loopback, where port 8333 is published.
- **Vended credentials (run):** each table load returns an access key, secret and session token.
  Credentials issued for one table read that table's files; reading another table's file, listing
  the warehouse, and writing next to another table were all refused.
- **Restart (run):** data and tables survive a restart of the store.
- **Remote signing (read):** Lakekeeper's docs say SeaweedFS does not check every part of a signed
  request, and to use vended credentials with it. `remote-signing-enabled: false` is documented
  and untested.

### 6.4 DuckDB 2.0.1 on Iceberg

All run, through Lakekeeper, on both stores.

- **Attach:** `ATTACH '<warehouse>' AS lake (TYPE iceberg, URI '<catalog>/catalog',
  AUTHORIZATION_TYPE 'none')`. Vended credentials are the default delegation mode.
- **Works:** `CREATE TABLE ... PARTITIONED BY (year(col))` and `month(col)`; `INSERT`; `UPDATE`;
  `DELETE`; `ALTER TABLE` add column, rename column, widen INTEGER to BIGINT; `CREATE VIEW`;
  `iceberg_snapshots`, `iceberg_files`, `iceberg_load_table_response`;
  `CALL iceberg_rewrite_data_files(...)`; a version 3 table with a deletion vector.
- **MERGE:** conditional `WHEN MATCHED AND ... THEN UPDATE`, `WHEN NOT MATCHED THEN INSERT` and
  `WHEN NOT MATCHED BY SOURCE AND ... THEN DELETE` work in one statement. A merge that changes
  nothing creates no snapshot.
- **Time travel:** `AT (VERSION => <snapshot id>)` and `AT (TIMESTAMP => ...)`. An old snapshot is
  read with the schema it had.
- **Transactions:** `BEGIN; DELETE ...; INSERT ...; COMMIT` is atomic for readers. A second
  connection saw the old rows until the commit. It produces two snapshots.
- **Does not work:** `CREATE OR REPLACE` for tables or views; `ALTER VIEW`; `RETURNING` on
  `MERGE`.
- **Deletes are merge-on-read:** deleting a whole year wrote 147 MB of delete files; no shortcut
  drops the partition.
- **Multipart uploads:** files of 10 to 12 MB were uploaded in two parts each (seen in Garage's
  request log; not inspected on SeaweedFS, where the same writes succeeded).

### 6.5 Two DuckDB versions cannot share tables

- **Fact (run):** dbt-oss 2.0.11 downloads its own DuckDB 1.5.4 driver. When that DuckDB updates
  or deletes rows in an Iceberg table, it writes a delete manifest whose file header says
  `content: data`, while the manifest list says the manifest holds deletes.
- **Effect (run):** DuckDB 2.0.1 checks the header and refuses the whole table: "Manifest file ...
  header does not match its manifest-list descriptor". PyIceberg does not check and still reads
  it. Tables that 1.5.4 only appended to stay readable.
- **Fix (run):** dbt looks for a system driver named `duckdb` before using its own (in its source:
  `LoadStrategy::SystemThenCdnCache` for DuckDB). An ADBC driver manifest `duckdb.toml` in a
  directory on `ADBC_DRIVER_PATH`, pointing at `libduckdb.so` from DuckDB's 2.0.1 release
  (`duckdb-shared-libs-linux-amd64.tar.gz`) with entrypoint `duckdb_adbc_init`, makes dbt run
  DuckDB 2.0.1. Every table dbt then wrote, with merges and deletes, was readable from Python.
- **This is documented behaviour, not a trick (read):** dbt's DuckDB setup page says dbt v2
  "checks for a system-installed DuckDB driver first and falls back to the bundled driver if none
  is found", and suggests the `dbc` tool to install one. The manifest format and
  `ADBC_DRIVER_PATH` are part of Apache Arrow ADBC's driver-manifest specification.
- **Why the manifest is written by hand:** `dbc` sends a stable machine ID to its vendor on every
  install and has no opt-out (read in its docs). The manifest is five lines of TOML.
- **Cost:** dbt's own driver adds helper functions that some of its cross-database macros may
  use. None was needed in the spike. This is untested beyond the spike's models.
- **If dbt ever stops honouring a system driver:** pin the Python side to the DuckDB version dbt
  ships instead, and re-check what that version lacks (compaction was only tested on 2.0.1).

### 6.6 dbt v2 (dbt-oss 2.0.11)

- **Catalogs (run):** `catalogs.yml` with `type: iceberg_rest` and a `duckdb` block (`endpoint`,
  `warehouse`, `authorization_type: NONE`, `access_delegation_mode: VENDED_CREDENTIALS`) attaches
  the catalog. Models select it with `catalog_name`. `flags: use_catalogs_v2: true` is set.
- **Materializations (run):**
  - `table`: `DROP TABLE IF EXISTS`, `CREATE TABLE`, `INSERT`. The table has one snapshot after
    every run.
  - `incremental` with `merge`: on the first run, create and insert. Later, a temporary table and
    `MERGE ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT`. A list as `unique_key`
    works. Every matched row is updated, changed or not.
  - `incremental` with `delete+insert`: works.
  - `view`: fails. On DuckDB 2.0.1 dbt creates a temporary view and cannot rename it, and it had
    already dropped the table of the same name. On dbt's own 1.5.4, `CREATE VIEW` itself fails.
  - `ephemeral`: works.
- **Merge options (run):** `merge_exclude_columns` works. `merge_update_condition` and
  `merge_clauses` are rejected as unknown keys.
- **Hooks (run):** a `post_hook` running `DELETE FROM {{ this }} WHERE ...` works.
- **Project file (run):** `dbt_project.yml` cannot see a `var` defined in its own `vars` block;
  `env_var` works there.
- **Tests (run):** `not_null` tests ran as part of `dbt build`.
- **Read in dbt's Iceberg guide:** `persist_docs` and `grants` fail on DuckDB Iceberg tables and
  must stay off.
- **Not tested:** `dbt seed` into the catalog, `env_var` inside `catalogs.yml`, partitioning a
  dbt-built table, dbt unit tests.

### 6.7 Dagster with dbt v2

- **Run:** `@dbt_assets` with `DbtCliResource` ran `dbt build` on dbt-oss, for all models and for
  a subset. Models became assets keyed `[schema, name]`; tests became asset checks.
  Materializations carry `Execution Duration`, `invocation_id`, `status` and `unique_id`.
- **Read (Dagster's docs, which call dbt v2 support a preview):** Dagster uses an executable named
  `dbtf` on `PATH` if there is one, else `dbt`. Row counts are unavailable. Models without any
  `ref()` or `source()` are dropped from non-default selections when dbt-core is not installed.
- **From `weather-pipeline` (verified there on dagster-dbt 0.29.25):** a dbt source named `raw`
  with table `x` gets the asset key `raw/x`, which joins the Python and dbt lineage.
  `AutomationCondition.eager()` needs its `any_deps_missing` guard removed when some upstream
  partitions are never materialized.

### 6.8 Measurements

Host-run DuckDB 2.0.1 with a 3 GB memory limit and 6 threads, 2025 from a local copy.

| Operation | Time | Written |
|---|---|---|
| Plain `INSERT` of the year, partitioned | 6 s | 128 MB in 12 files |
| `MERGE` of the year into an empty table | 55 s | 119 MB |
| `MERGE` of the unchanged year | 48 s | nothing, no snapshot |
| `MERGE` with 100,989 changed, about 100,000 new and about 1,000 removed rows | 42 s | 2.3 MB |
| Delete and re-insert the year in one transaction | 23 s | 270 MB |
| Compaction after that | 10 s | 126 MB |
| dbt build: a 36M-row staging table, two marts, two tests | 4 to 5 s | |

- **Small files (run):** dbt on DuckDB 1.5.4 wrote the 36M-row table as 68 files of 2 to 7 MB.
  Not re-measured on 2.0.1.
- **Storage is never reclaimed (run):** after compaction and expiring every old snapshot with
  PyIceberg, 516 MB stayed in the table's folder while the table referenced 126 MB.

## 7. Architecture

```
            NOAA public bucket (anonymous)
                      │ read
┌─────────────────────▼──────────────────────┐          ┌──────────────────────────┐
│ Host: uv environment                        │  REST    │ Lakekeeper (catalog)     │
│   Dagster ─ runs ─▶ Python assets (DuckDB)  ├─────────▶│   state in Postgres      │
│          └─ runs ─▶ dbt (same DuckDB)       │◀─────────┤   vends credentials      │
└─────────────────────┬──────────────────────┘ table +  └────────────┬─────────────┘
                      │ S3, with the vended     credentials           │ STS: temporary
                      │ credentials                                   │ credentials
                      ▼                                               ▼
              ┌──────────────────────────────────────────────────────────┐
              │ SeaweedFS (S3 + STS): Parquet data files, Iceberg metadata │
              └──────────────────────────────────────────────────────────┘
```

### 7.1 Services (Docker Compose)

- **`db`:** Postgres 17 with a named volume. Not published to the host.
- **`lakekeeper-migrate`:** one-shot, runs `migrate`.
- **`lakekeeper`:** runs `serve`. Port 8181 on loopback.
- **`seaweedfs`:** as in section 6.3, with a named volume, the network alias
  `seaweedfs.localhost`, and port 8333 on loopback.
- **A one-shot setup service** that bootstraps Lakekeeper and creates the warehouse. It must
  succeed when both already exist.
- **Warehouse:** named `lakehouse`, in a bucket of the same name, with the profile from section
  6.3, `remote-signing-enabled: false` and a hard delete profile.
- **Secrets:** generated once into a git-ignored `.env`: the Postgres password, Lakekeeper's
  encryption key, the store's key pair for Lakekeeper, and the STS signing key. Nothing secret is
  committed. An `.env.example` lists the names.

### 7.2 Access model

- Lakekeeper is the only holder of a long-lived storage key.
- DuckDB, in the pipeline and in dbt, attaches the catalog with no storage configuration at all.
  Each table load brings temporary credentials, configured to last one hour, that work for that
  table's folder only.
- The catalog itself is unauthenticated in the first version. Anything that can reach port 8181
  can get credentials, which is why the ports bind to loopback. The README must say this plainly.

### 7.3 Host side

- One Python package, `mini_lakehouse`, holding the Dagster definitions and the loading code.
- One dbt project inside the repo.
- A setup step that downloads the pinned `libduckdb.so`, verifies its checksum, and writes the
  ADBC driver manifest into a git-ignored directory. `ADBC_DRIVER_PATH` points there for every
  dbt invocation, including the ones Dagster starts.
- **Version guard:** a check that fails fast when the DuckDB version dbt reports
  (`select version()`) differs from the Python package's version. (As built, the guard reads the
  version of the library the manifest names, before dbt starts; an integration test runs
  `select version()` through dbt.)
- **Namespaces:** `raw`, `staging`, `marts`. `generate_schema_name` is copied from
  `weather-pipeline` so the names are used as written.

## 8. Data model and flow

```
NOAA yearly files ─sync─▶ raw.ghcn_daily ────────▶ stg_ghcn__observations ─▶ fct_daily_weather ─▶ fct_station_month
NOAA stations ────sync─▶ raw.ghcn_stations ─┐
NOAA countries ───sync─▶ raw.ghcn_countries ┼────▶ stg_ghcn__stations ─────▶ dim_station
NOAA states ──────sync─▶ raw.ghcn_states ───┘                                dim_element
        (Python, DuckDB)                        (dbt incremental merges)
```

(As built, the element list also flows through RAW: `reference/ghcn_elements.csv` ─sync─▶
`raw.ghcn_elements` ─▶ `stg_ghcn__elements` ─▶ `dim_element`. Section 17, R19.)

### 8.1 RAW

Written only by Python. Values are stored as NOAA publishes them; RAW adds three columns.

- **`raw.ghcn_daily`**, partitioned by year of `obs_date`, key `(station_id, obs_date, element)`:
  `station_id`, `obs_date` (date), `element`, `data_value` (bigint), `m_flag`, `q_flag`, `s_flag`,
  `obs_time` (text), and the three columns below.
- **`raw.ghcn_stations`**, key `station_id`: the nine fields of the stations file.
- **`raw.ghcn_countries`** and **`raw.ghcn_states`**, key `code`: code and name.
- **`raw.ghcn_elements`** (added during the build, R19), key `element`: element, description,
  unit and scale, from the committed `reference/ghcn_elements.csv`.
- **Added to every RAW table:**
  - `_loaded_at`: when the row was first written.
  - `_updated_at`: when the row last changed: written, changed, marked deleted, or restored.
  - `_deleted_at`: when the row was found missing from the source; null while it is present.

### 8.2 The sync

One routine serves every RAW table. Given a source relation, a target table, the key columns, the
compared columns and a **scope** (the part of the target the source speaks for: one year of
observations, or a whole reference table), it does this:

1. **Validate the source.** The expected columns exist, the scope is not empty, and the key is
   unique. On failure, stop without writing.
2. **Fast path.** If the target has no rows in the scope, insert the source and stop.
3. **Compute the change set** by comparing source and target on the key:
   - in the source only: **insert**
   - in both, and a compared column differs or the row is marked deleted: **update** and clear
     the deletion mark
   - in the target only, and not already marked deleted: **mark deleted**
   - identical: nothing
4. **Guard.** If the rows to mark deleted exceed a configurable share of the scope's live rows
   (default 5%), stop without writing. A truncated source must not empty a table. An explicit
   override exists for real mass removals.
5. **Apply the change set in one commit**, stamping `_updated_at` with the time of the write. If
   the change set is empty, write nothing.
6. **Report** the counts of inserted, updated and deleted rows, and the snapshot written, if any.

Design points:

- **Two steps, not one statement.** `MERGE` cannot return what it did on Iceberg, so the change
  set is computed first. That gives exact counts, makes an empty change set free, lets the guard
  run before any write, and makes step 3 plain SQL that can be unit-tested without the services.
- **Where files come from.** A source object knows the root (`s3://noaa-ghcn-pds` by default) and
  builds the paths. Tests point it at a local folder with the same layout. DuckDB reads the files
  itself, so there is no HTTP client to fake.
- **Fixed-width files** are parsed in SQL from single-column text.
- **Idempotent.** Running any sync twice in a row writes nothing the second time.

### 8.3 STAGING

dbt models, one per RAW table, doing light cleaning only. Deleted rows are kept and flagged, so
the models downstream can see a deletion as a change.

- **`stg_ghcn__observations`**, key `(station_id, obs_date, element)`: renamed flag columns,
  `passed_quality_check` (the quality flag is empty), `is_deleted`, and `_updated_at` carried over.
  The value stays in NOAA's units.
- **`stg_ghcn__stations`**: typed coordinates, elevation with -999.9 as null, trimmed names,
  `country_code` taken from the station ID, joined to the country and state names, `is_deleted`.
- **`stg_ghcn__elements`** (added during the build, R19): the element list with `is_deleted`.

### 8.4 MARTS

No deleted rows and no rows that failed NOAA's quality check.

- **`dim_station`:** one row per live station, with country and state names.
- **`dim_element`:** element code, description, unit and scale, for the elements the marts use
  and the other common ones. Hand-written from NOAA's readme. (As built, it reads
  `stg_ghcn__elements`, not a seed: R19.)
- **`fct_daily_weather`:** one row per station and day: `tmax_c`, `tmin_c`, `prcp_mm`, `snow_mm`,
  `snwd_mm`, converted to natural units. A row exists when at least one of the five has a valid
  observation that day.
- **`fct_station_month`:** one row per station and month: average maximum and minimum
  temperature, total precipitation and snowfall, and the number of days each was observed. Built
  from `fct_daily_weather` only.

### 8.5 Rules for dbt models on this stack

1. **Scheduled models are incremental merges with a `unique_key`.** No `table`, no `view`.
2. **A model selects only the rows it must write.** dbt's merge updates every matched row.
   - **Watermark models** (`stg_ghcn__observations`, `fct_daily_weather`) read rows whose
     `_updated_at` is later than the newest one already in the model. `fct_daily_weather`
     combines rows, so it first finds the station-days touched since the watermark and recomputes
     those in full.
   - **Difference models** (`stg_ghcn__stations`, `dim_station`, `dim_element`,
     `fct_station_month`) compute their full result and select only the rows that differ from
     what the model already holds. `fct_station_month` is one of these because the rows removed
     from `fct_daily_weather` leave no timestamp behind for a watermark to find. Recomputing it
     costs one aggregation over the daily fact per run. (As built, on 2026-12-02,
     `stg_ghcn__elements` is a difference model too: R19.)
3. **Deletions are applied to MARTS by a hook**, since dbt's merge cannot delete. After a run, a
   mart holds no row whose source rows are all deleted or failed: `fct_daily_weather` loses
   station-days with no valid observation left, and a difference model loses every row that is
   no longer in its recomputed result.
4. **The first build of a model is a plain create and insert**, which is fast. Merging is about
   nine times slower per row, so after a large backfill the dbt models are rebuilt with
   `--full-refresh`. The README documents this. A full refresh is one statement per model and is
   proven at the default scale only. (As built, it ran only on the test fixture; dbt inserts into
   a new table and swaps it in by renaming. Section 17.)
5. **`env_var`, not `var`,** for anything `dbt_project.yml` must vary. `persist_docs` and `grants`
   stay off.
6. **Tests:** `unique` and `not_null` on every key (a single key column is derived where the key
   is composite), `relationships` from the facts to `dim_station`, `accepted_values` where the
   set is closed, and the `is_between` test copied from `weather-pipeline` for physical ranges.
   (As built, `stg_ghcn__observations` has `not_null` on its three key columns and no `unique`
   test; the plan left it out. Section 17.)

### 8.6 One writer at a time

The watermark is a timestamp. If two writers overlapped, a commit stamped earlier could land after
a later one had already been consumed, and its rows would be skipped for good. The first version
therefore allows one writer at a time and stamps `_updated_at` at write time. This is a stated
limitation, not a solved problem.

It is enforced in two places, because `weather-pipeline` showed that `dg launch` runs in-process
and skips Dagster's run queue:

- Dagster's instance config caps concurrent runs at 1, as in `weather-pipeline`.
- Every writing connection, in Python and around each dbt invocation, first takes a lock file on
  the host. That holds no matter how a run was started. It works because the first version is one
  machine by design.

## 9. Orchestration

- **Assets:**
  - `raw/ghcn_daily`, one partition per calendar year from 1750 through the current year.
  - `raw/ghcn_stations`, `raw/ghcn_countries`, `raw/ghcn_states`, unpartitioned (and, as built,
    `raw/ghcn_elements`: R19).
  - Every dbt model, keyed `[schema, name]`, with the dbt sources resolving to the `raw/...` keys
    so the lineage is continuous.
- **Daily refresh:** at 12:00 UTC (configurable), sync the current and the previous year and the
  reference tables, then build the dbt models once. Older years change only when someone
  backfills them. (As built: two schedules on one cron in `defs/automation.py`, and dbt follows
  through the automation sensor, which can split the build into two runs. Section 17.)
- **Backfill:** one command loads any range of years into RAW, including the full history. The
  dbt models are only promised to build over the default years (success criterion 8). (As built,
  on 2026-12-02: `make backfill YEARS=...` loads a range, but a range over a past year without
  files fails, so `make backfill YEARS=1750...2026` stops at 1751. `make backfill-all` launches one
  run per range of published years: R29 in section 17.)
- **Checks:** dbt tests appear as asset checks. Each RAW sync also checks that the scope's live
  row count equals the source's row count and that no live key is duplicated. (As built,
  both are blocking checks: section 17, M2.)
- **Run metadata:** every sync records its counts, the source's file count and size, and the
  snapshot ID.
- **Concurrency:** one writer at a time (section 8.6).
- **Retries:** network and service errors are retried with backoff. Validation and guard failures
  are not, as a retry cannot fix them. (As built, on 2026-12-02: only the RAW assets retry, three
  times with exponential backoff from 10 s. The dbt asset has no retry policy, so a network error
  during `dbt build` fails the run.)
- **How Dagster runs day to day:** on demand, as in `weather-pipeline`. `dg dev` is started by
  hand with `DAGSTER_HOME` pointing at a versioned instance config in the repo. Nothing keeps it
  running or restarts it after a reboot.
  - The schedules fire only while it is up.
  - A missed day needs no backfill: every sync covers a whole year, so the next run catches up.
  - The documented commands (load, backfill, compaction, full refresh) work with or without
    `dg dev` running; the writer lock keeps them from overlapping. (Not tried with `dg dev`
    running: both would then use `.dagster_home`'s storage at once.)
  - Running Dagster as an always-on service is on the postponed list.

## 10. Table maintenance

- **Compaction** runs on a schedule (weekly by default) and on demand. For each table it calls
  `iceberg_rewrite_data_files` when the table has more small files or delete files than a
  threshold, and records what it rewrote. (As built, it counts only the files a rewrite can
  reach, and rewrites a table once when it holds files of an older partition spec: R27, R30 to
  R32 in section 17. Since the final review, the thresholds are per partition and measure what
  deletes cost: section 17, F1.)
- **Why a threshold:** every compaction leaves the replaced files behind, and nothing frees them
  (section 6.8). Compaction is kept rare on purpose.
- **Not in the first version:** snapshot expiry and orphan-file cleanup. The README states that
  storage grows and by roughly how much. (DuckDB 2.0.1 turned out to have
  `iceberg_expire_snapshots`; it removes snapshots but deletes no file. Section 17.)

## 11. Error handling

| Failure | Behaviour |
|---|---|
| NOAA unreachable, or an S3 error while reading | The run retries with backoff, then fails. Nothing is written, because writing starts only after the source is read. |
| Source has unexpected columns, an empty scope, or duplicate keys | Validation fails before any write. Not retried. |
| Too many rows would be marked deleted | The guard stops the sync before any write. Not retried. An override exists. |
| Catalog or store down | Attach or commit fails; the run fails. A commit is atomic, so no partial change is visible. |
| A write fails halfway | The table stays at its previous snapshot. |
| A dbt test fails | `dbt build` fails that step and skips the models downstream. The failed check is visible in Dagster. |
| dbt and Python report different DuckDB versions | The version guard fails before anything runs. |
| A run outlasts the one-hour credentials | Not handled in the first version. At the default scale every statement takes seconds to minutes, and a RAW backfill works year by year. A dbt full refresh over many more years could exceed the hour, which is one reason that scale is postponed. |

## 12. Testing and CI

The approach is carried over from `weather-pipeline`: tests never touch the network source, and
end-to-end tests run against temporary storage.

- **Unit tests** need no services and no network:
  - parsing of the three fixed-width files
  - the change set: new, changed, unchanged, removed, restored, and the guard
  - source paths and configuration
  - the Dagster definitions load, with the expected asset keys and partitions
- **Integration tests** need the Compose services and nothing else. They use a fixture in NOAA's
  layout: a few stations, two years, the core elements, and trimmed reference files, small enough
  to commit. They run in their own warehouse, created and removed by the test session, and never
  touch the real one.
  - sync: first load, unchanged reload (no new snapshot), changed source (only the differences,
    with deletion marks and a restore)
  - the table-format behaviours: a failed load leaves the table unchanged; a snapshot from before
    a change is still readable; a column can be added and old snapshots still read; rows can be
    updated and deleted
  - credentials issued for one table cannot read another
  - end to end through Dagster: sync, dbt build, expected rows in the marts; then a changed
    source, and the marts follow, including deletions
  - compaction keeps the row count
  - the version guard
- **CI (GitHub Actions):** one job for `ruff` and the unit tests; one job that sets up the driver,
  starts the services, runs the integration tests and removes the services. CI never reads from
  NOAA. The workflow must be shown to pass in a real run on the private GitHub repository.
- **Method:** test-driven. Each test is written before the code it covers.

## 13. Documentation

- **`README.md`:** what the project is and why; an architecture diagram; quick start; how a
  change travels from NOAA to a mart; the access model; the design decisions with the measured
  numbers behind them; known limitations, with storage growth first; data attribution.
- **`docs/postponed.md`:** kept up to date.
- **`EXERCISES.md`:** written at the end, in the style of `weather-pipeline`'s: ordered
  exercises on the finished lakehouse, each with a way to check the result. Candidates: read a
  table as it was before a change, trip the deletion guard, add a column, backfill a decade,
  and write the missing orphan-file cleanup.
- **`CLAUDE.md`:** written at the end, as in `weather-pipeline`.

## 14. Repository layout

A starting point; the builder may adjust it.

```
mini-lakehouse/
├── README.md, EXERCISES.md, CLAUDE.md, Makefile, pyproject.toml, uv.lock, .python-version, .env.example
├── compose.yaml                  # services from section 7.1
├── scripts/                      # setup: .env, libduckdb + driver manifest
├── src/mini_lakehouse/
│   ├── definitions.py
│   ├── lakehouse.py              # DuckDB connection and catalog attach
│   ├── source.py                 # where NOAA's files are; reading them as relations
│   ├── sync.py                   # change set and apply (section 8.2)
│   ├── maintenance.py            # compaction
│   └── defs/                     # assets, checks, resources, automation
├── dbt_project/                  # dbt_project.yml, profiles.yml, catalogs.yml, models, macros, tests
├── tests/                        # unit/, integration/, fixtures/
├── docs/                         # postponed.md, superpowers/specs, superpowers/plans
└── .github/workflows/ci.yml
```

`spike/` is not part of the repository. The plan may copy snippets that are known to work from it
(service definitions, attach statements, the driver manifest), but nothing is built on top of it.

## 15. Left to the builder

**Free choices:** names of modules, functions, environment variables and Make targets; the exact
columns beyond those named here; thresholds and their defaults where a default is given as
"configurable"; how the Compose setup service is written; the fixture's exact content.

**Verified on 2026-12-01 while writing the plan** (run, in the spike, with dbt on DuckDB 2.0.1):

| Point | Result |
|---|---|
| One `MERGE` with several `WHEN MATCHED` branches on Iceberg | Works, one snapshot. The sync applies its change set this way. |
| Computing a year's change set as a plain join | 15 to 17 s for 36.4M rows. Applying 195,632 changes took 1.7 s, so a changed year costs about 18 s, not the 42 s of a single `MERGE`. |
| `dbt seed` into the Iceberg catalog | Works, and a second seed keeps the table. `dim_element` comes from a seed. (No longer true: a seed is rewritten on every build, so the element list became a RAW table. Section 17, R19.) |
| `env_var` inside `catalogs.yml` | Works. Tests select their own warehouse this way. |
| Partitioning a dbt-built table | A `post_hook` running `alter table {{ this }} set partitioned by (year(obs_date))` works and is safe to repeat. Files from the first build stay unpartitioned; later writes are partitioned. (Compaction could never reach the merge deletes against those files, so `make compact` rewrites such a table once into the default spec. Section 17, R32.) |
| `remote-signing-enabled: false` | Works. The table config then carries vended credentials and no signer settings. |
| Setup twice | A second bootstrap call returns 400. `GET /management/v1/info` reports `bootstrapped`, and `GET /management/v1/warehouse` lists warehouses, so the setup service checks first. Deleting an empty warehouse returns 204. |
| dbt's file sizes on DuckDB 2.0.1 | The 36M-row table came out as one 103 MB file. The small files were a 1.5.4 effect. |
| dbt's cross-database macros on DuckDB's official library | `datediff`, `date_trunc`, `dateadd`, `concat` and `safe_cast` work. |

**Still open, each with a fallback** (the plan settles them in the task that needs them; section 17
says how each was settled):

| Open point | If it does not work |
|---|---|
| The mechanism for the daily refresh of two yearly partitions followed by one dbt build | A schedule that requests both years in one run, with `eager()` on the dbt assets as in `weather-pipeline`. |
| `seaweedfs.localhost` resolving on a GitHub Actions runner | Add the name to the runner's hosts file in the workflow. |
| The physical ranges and the `relationships` test against real 2024 to 2026 data | Set the ranges from the data, and downgrade a test to a warning only with a stated reason. |

## 16. Out of scope

Everything in [postponed work](../../postponed.md), plus: deployment beyond one machine, any
change to `weather-pipeline`, and keeping the spike.

## 17. Changes during the build

Written on 2026-12-02, at the end of the build. One line per change: what changed, why, and the
commit that made it. R1 to R33 are the numbers of the rulings in the build's working notes,
which are not part of the repository. Rulings that only fixed tests, process or wording are left
out. Numbers come from [docs/measurements.md](../../measurements.md).

**Services and setup**

- **R2** (3a488b6): SeaweedFS's IAM file holds the key pair and the STS signing key, so Compose
  renders it from `.env` as an inline `configs` entry. No secret file exists in the repository.
- **R3, then 3efabc6:** `make up` waits for the three long-running services, then runs the setup
  job in the foreground with `docker compose run`. `up --wait` fails on one-shot services, and
  `compose wait` raced with a setup job that had already exited.
- **R7** (abd26ed): the CI unit job also downloads the DuckDB library and writes the driver
  manifest, because the unit tests parse the dbt project and dbt always runs with the manifest.
  *Note, 2026-12-03:* the step is not needed for that reason: `dbt parse` loads no DuckDB driver
  (tested with an empty `ADBC_DRIVER_PATH` and an empty cache; see `docs/development.md`). The
  step stays so CI installs the driver the way `make setup` does.

**RAW and the sync**

- **R16** (aeee63f): the sync's `MERGE` names its insert columns, so it keeps working after a
  column is added to a RAW table.
- **R18** (aeee63f): the sync validates the source before it creates the table, so a bad first
  sync creates nothing (section 8.2, step 1; the plan had the order reversed).
- **R19** (9680456): the element list is a RAW table, `raw.ghcn_elements`, synced from the
  committed `reference/ghcn_elements.csv` and staged by `stg_ghcn__elements`, instead of a dbt
  seed. dbt rewrote the seed on every build, so an unchanged build wrote snapshots: the anti-goal
  "a daily run that rewrites data that did not change" outranked section 15's seed.
- **R23** (f2ebc2e): a run over several years records each year's own numbers as that year's
  metadata. The two RAW checks run once per run and pass only if every year passes, with
  per-year detail; partitioned asset checks are a preview feature in Dagster 1.13.31.
- **R24** (f2ebc2e): only "no files found" and unreadable files are a `SourceError`. HTTP and
  connection errors propagate, so the asset's retry policy retries them (section 9).
- **R25** (f2ebc2e): each sync records the source's file count and bytes (section 9; the plan
  had left them out).
- **R26** (f2ebc2e): the current UTC year is skipped with a warning while NOAA has no files for
  it, and the schedule's range stops at the last year the code location knows. Otherwise the run
  on 1 January fails.
- **R29** (79bea35): `make backfill-all` is the one command for the full history. NOAA has no
  files for 1751 to 1762, and a range over a past year without files fails by design, so the
  command lists the years NOAA publishes and launches one run per range of consecutive years.
  Against NOAA it ran only as a dry run (it plans 1750 and 1763 to 2026); the measured full
  history was those two ranges launched by hand, and the command ran end to end only on test
  data (`tests/integration/test_backfill.py`).
- **F3** (final review): `make backfill-all` refuses the main warehouse unless
  `ARGS=--into-main` is given, and says how to use a second one. `make warehouse NAME=...` creates
  one with `scripts/lakekeeper_setup.sh NAME`, which now takes the name (the main warehouse keeps
  its `warehouse/` prefix, any other gets `NAME/`); the integration tests' `create_warehouse`
  runs the same script. `make backfill` and `make backfill-all` take `WAREHOUSE=` and record a
  second warehouse's runs in `.dagster_homes/<name>`, not in `.dagster_home`. Before, the
  documented command put 3.26 billion rows into `lakehouse`, and the only way to make a second
  warehouse was a test helper.
- **Task 13** (bb47d95, 62bc549): the full history went into a second warehouse,
  `lakehouse_full`, not the main one. dbt reads all of RAW, and STAGING and MARTS are promised for
  the default years only (criterion 8). No year broke the key or scope rules, so R13 (skip such
  years) was never needed.

**dbt**

- **R11** (108a519): `fct_daily_weather` writes a tombstone only for a station-day it holds, so a
  build after a deletion-only change writes nothing the second time.
- **R20** (71dd095): dbt runs with `TZ=UTC`. dbt-oss 2.0.11 stores `TIMESTAMPTZ` columns as
  `TIMESTAMP`, converted in the session's zone, which is the process's zone; DuckDB's `TimeZone`
  setting in `profiles.yml` did not change that. In the host's zone (Europe/London), the
  watermarks would shift with daylight saving time.
- **R22** (54b29c0): the difference marts compare their result with the mart's live rows only
  (`where not _is_deleted`). The merge and the tombstone delete are two commits, and a run that
  dies between them must not make the next run delete a live row.
- **M3** (final review): dbt-oss 2.0.11 stores a BIGINT expression as a 32-bit INTEGER column:
  `stg_ghcn__observations.value` (RAW's `data_value` is BIGINT) and
  `fct_station_month.total_snow_mm` were INTEGER in the catalog although the models cast to
  BIGINT. GHCN's values fit (at most 99,980). The models now cast to INTEGER, and
  `test_dbt_marts.py::test_dbt_stores_bigint_results_as_32_bit_integers` fails if a dbt-oss
  version keeps BIGINT. Where the narrowing happens was not traced.
- **F2** (final review): plain `dbt` stops at parse. `dbt_env` sets `MINI_LAKEHOUSE_DBT_ENV=1`,
  and `catalogs.yml` raises a compiler error naming `uv run python -m mini_lakehouse.dbt_runtime`
  without it; its warehouse and endpoint have no defaults. Before, `uv run dbt build` in
  `dbt_project/` reached the main warehouse with dbt's own DuckDB 1.5.4, the host's zone and no
  writer lock, and one merge would have left STAGING and MARTS unreadable (section 6.5).
- **R28** (e5815e9): `LAKEHOUSE_THREADS` defaults to 4, not the plan's 6, and is passed to dbt's
  DuckDB, which otherwise took one thread per core (16). At 3GB, 6 threads ran
  `fct_daily_weather`'s `unique` test out of memory in 3 of 4 runs; 4 threads passed 4 of 4.
- **The plan, not a ruling:** `stg_ghcn__observations` has `not_null` on its three key columns
  and no `unique` test (section 8.5, rule 6). Duplicate keys are stopped earlier: the sync rejects
  them in the source, and a RAW check looks for them after every sync. That check, like the
  other RAW check, is blocking (M2, final review): a failure fails the run after the sync has
  committed, so `make load` stops before dbt and the automation sensor holds back the models
  that read the table. Before, a failed check was only shown in the UI.

**Dagster**

- **R10, R12** (abd26ed): the dbt asset takes the writer lock once and starts dbt through
  `DbtCliResource`, with the venv's `dbt` and with `dbt_env` applied to `os.environ` around each
  call (the resource has no `env` parameter). It does not use `run_dbt`, which takes the lock
  itself: the lock is not reentrant.
- **Task 10** (abd26ed): the daily refresh is two schedules on one cron, `daily_refresh` (the
  two years) and `daily_reference_refresh` (the four reference tables). Dagster's scheduler
  launches a schedule's own job only and ignores a `RunRequest`'s `job_name`; a probe showed it.
  dbt follows through the automation sensor.

**Maintenance**

- **R27** (4a33700): the small-file threshold counts only small files that share a partition
  with another small file. With one file per year, the full history would otherwise cross it
  every week with nothing to merge.
- **R30, R31** (e8c386e): DuckDB 2.0.1's `iceberg_rewrite_data_files` chooses files by size only
  and never rewrites a lone file, so the delete files beside a lone file cannot be applied. The
  check counts only delete files that a rewrite can reach, judged with the rewrite's own size band
  (75% to 180% of the 512 MiB target), and the report counts delete files after the rewrite.
- **R32** (f34e52c): a table with data files of an older partition spec (a dbt first build,
  written before its post-hook partitions the table) is rewritten once, every file, into the
  default spec; otherwise its merge deletes could never be compacted. On the default years this
  added 847,142,452 bytes, and the replaced files stay.
- **F1** (final review): the thresholds are judged per partition, by what deletes cost: a
  partition needs compaction when its position-delete rows reach 10% of its data rows, it holds
  100 delete files, or it holds more than 100 small files to merge
  (`LAKEHOUSE_COMPACT_DELETE_SHARE`, `_DELETE_FILES`, `_SMALL_FILES`). The table-wide rule (more
  than 5 delete files or 20 small files) would have rewritten the two years the daily refresh
  changes, 786,607,728 bytes in the four tables, about every week. The review's ruling kept 20
  small files; at one small file per changed partition per day that alone would start a round
  every one to three weeks, so the default is 100, in line with the delete-file count.

**Facts that turned out different**

- NOAA had files for 265 years on 2026-12-02: 1750, and 1763 to 2026. 14,177 files,
  9,459,945,082 bytes (section 6.2 counted 14,292 files and 9.6 GB on 2026-11-30).
- SeaweedFS used up to 2.0 GiB in the default load and 2,385 MiB in the full-history load
  (3.3 GiB right after it), more than the spike's 0.5 to 1.2 GiB (section 4.2).
- DuckDB 2.0.1's iceberg extension has `iceberg_expire_snapshots`. In a throwaway warehouse it
  removed old snapshots from the table's metadata and deleted no file, not even the files that
  only those snapshots referenced. Storage is still never reclaimed (section 10;
  [postponed work](../../postponed.md) has the details).
- Dropping a table deletes no file either: the 1,165,213,657 bytes of the first, failed default
  load's dropped tables are still in the bucket.
- `make full-refresh` (`dbt build --full-refresh`) ran only on the test fixture, on 2026-12-02,
  not on the default years. dbt inserts into `<model>__dbt_tmp`, renames the live table away,
  renames the new one into place and drops the old one: the model's snapshot history starts
  again, its old files stay, and its new file is in partition spec 0 again.
- Vended tokens are valid for one hour from when they are issued, but the catalog reuses them: a
  load at 07:16 UTC got a token issued at 06:49:46 UTC. A run can start with much less than the
  hour of section 7.2.

**Section 15's open points, as settled**

- The daily refresh of two years followed by dbt: two schedules and the automation sensor
  (above).
- `seaweedfs.localhost` on a GitHub Actions runner: it resolves (to `::1`) with no hosts entry.
- The physical ranges and the `relationships` tests passed on real 2024 to 2026 data without a
  change.
