# The dbt project

The reference for `dbt_project/`: how dbt is run here and why, the configuration, every model and
test, the patterns the models follow, and what dbt-oss 2.0.11 does differently on this stack. How
the models fit into the whole system: [architecture.md](architecture.md#how-a-change-flows-through-the-layers).

## How dbt is run

**Never run plain `dbt`.** Run it through the project's wrapper:

```bash
uv run python -m mini_lakehouse.dbt_runtime <dbt args>
```

`dbt_runtime.main` calls `run_dbt(args, Settings.from_env())`, which:

1. calls `check_driver()` ([The driver](#the-driver));
2. takes the writer lock ([architecture.md](architecture.md#one-writer-at-a-time));
3. runs the venv's `dbt <args> --profiles-dir .` in `dbt_project/`, with the environment from
   `dbt_env(settings)`;
4. prints dbt's output when dbt exits (it is captured, so nothing shows until then:
   [postponed](postponed.md#smaller-items), M10) and returns dbt's exit code.

Commands used with the wrapper:

```bash
uv run python -m mini_lakehouse.dbt_runtime build --select <model>
uv run python -m mini_lakehouse.dbt_runtime build --full-refresh      # what make full-refresh runs
uv run python -m mini_lakehouse.dbt_runtime test --select unique_fct_daily_weather_daily_weather_id
uv run python -m mini_lakehouse.dbt_runtime ls --select stg_ghcn__stations+ --resource-type model
uv run python -m mini_lakehouse.dbt_runtime show --inline "select version() as duckdb_version"
uv run python -m mini_lakehouse.dbt_runtime parse
```

The last three were run while writing this guide. The integration tests run `build --select
<models>` through `run_dbt` (the `build` helper); `test --select` and `build --full-refresh` were
run for [measurements.md](measurements.md), the full refresh on the test fixture only.

The warehouse comes from `LAKEHOUSE_WAREHOUSE` like everything else, so
`env LAKEHOUSE_WAREHOUSE=<name> uv run python -m mini_lakehouse.dbt_runtime build` builds in
another warehouse.

### What `dbt_env` sets

`dbt_env(settings)` returns the caller's environment plus:

| Variable | Value | Why |
|---|---|---|
| `TZ` | `UTC` | dbt-oss stores RAW's `TIMESTAMPTZ` as a `TIMESTAMP` converted in the process's zone. In UTC, the stored wall time, and so every watermark, does not move with the host's zone or daylight saving time. DuckDB's `TimeZone` setting in `profiles.yml` did not help (R20). |
| `ADBC_DRIVER_PATH` | `.drivers/manifests` (absolute) | dbt loads DuckDB 2.0.1 from the manifest there instead of its own 1.5.4 |
| `DBT_SEND_ANONYMOUS_USAGE_STATS` | `false` | Telemetry off (spec section 3) |
| `DBT_DISABLE_VERSION_CHECK` | `true` | No version check (spec section 3) |
| `MINI_LAKEHOUSE_DBT_ENV` | `1` | The marker `catalogs.yml` requires (F2) |
| `LAKEHOUSE_CATALOG_URI`, `LAKEHOUSE_WAREHOUSE` | from `Settings` | Read by `catalogs.yml`, which has no defaults for them |
| `LAKEHOUSE_MEMORY_LIMIT`, `LAKEHOUSE_THREADS` | from `Settings` ([defaults](operations.md#settings)) | Read by `profiles.yml` for DuckDB's own settings. Without them DuckDB in dbt took one thread per core and ran out of memory (R28; [measurements](measurements.md#why-the-dbt-build-ran-out-of-memory-and-the-fix)). |

### What plain `dbt` does

`catalogs.yml` renders the catalog endpoint only when `MINI_LAKEHOUSE_DBT_ENV` is `1`. Otherwise it
raises a compiler error, so plain `dbt` stops at parse, before any catalog is touched:

> Run dbt as `uv run python -m mini_lakehouse.dbt_runtime <dbt args>`, not plain dbt: plain dbt
> uses its own DuckDB 1.5.4, the host time zone and no writer lock.

`tests/unit/test_dbt_runtime.py::test_dbt_without_dbt_env_stops_at_parse` checks this, with and
without `LAKEHOUSE_*` exported. Setting the marker by hand would get past the check and bring
back those three problems (reasoning from `catalogs.yml` and `dbt_env`): tables that DuckDB 1.5.4
updates or deletes rows in become unreadable to 2.0.1
(spec [6.5](superpowers/specs/2026-11-30-mini-lakehouse-design.md#65-two-duckdb-versions-cannot-share-tables)),
watermarks shift with the host's zone (R20), and nothing stops a second writer.

Never install `dbt-core`, `dbt` or a dbt adapter package next to `dbt-oss`. dbt-oss installs the
Python package `dbt` and the executable `.venv/bin/dbt` (read from its installed files); the
plan's global constraints say these packages collide with it. Not tried.

### Under Dagster

`src/mini_lakehouse/dbt_project.py` holds what Dagster needs:

- `DBT_PROJECT`, a `DbtProject` for `dbt_project/`;
- `DBT_EXECUTABLE`, the venv's `dbt` (left to itself, dagster-dbt takes `dbtf` or `dbt` from
  `PATH`), used by `dbt_resource()`;
- `dbt_environment(settings)`, which applies `dbt_env` to `os.environ` inside a `with` block and
  restores it afterwards, because `DbtCliResource.cli` has no `env` parameter;
- `prepare(settings)`, which writes `target/manifest.json` with `dbt parse --quiet` under
  `dbt_environment`.

`prepare` runs when the module is imported, if dagster-dbt reports a dev CLI
(`DAGSTER_IS_DEV_CLI`) or the manifest is missing. Every `dg` command sets `DAGSTER_IS_DEV_CLI`
(`dagster_dg_cli/cli/__init__.py`), so `dg dev`, `dg launch`, `dg check defs` and `dg list defs`
all parse the project when they load the code location (seen: `uv run dg list defs` rewrote
`target/manifest.json`). `tests/conftest.py` parses at the start of every pytest session. Any
other process that imports the definitions parses only if the manifest is missing; after editing
dbt files, run `uv run python -m mini_lakehouse.dbt_runtime parse` before using one.

The dbt asset (`defs/dbt.py`) runs `dbt build` through `DbtCliResource` inside `dbt_environment`
([how, and under which lock](architecture.md#how-the-dbt-asset-runs-dbt)). Dagster passes the
selected models to dbt. Each of its invocations gets a folder of its own under
`dbt_project/target/` (`lakehouse_dbt_assets-<hash>/`), with the compiled SQL, `run_results.json`
and a `dbt.log`.

### The driver

`make setup` runs `scripts/setup_driver.py`. It does nothing if `check_driver()` already passes.
Otherwise it downloads `duckdb-shared-libs-linux-amd64.tar.gz` of DuckDB 2.0.1 from DuckDB's GitHub
releases, checks its SHA-256 against `SHA256`, extracts `libduckdb.so` to
`.drivers/libduckdb-2.0.1/`, and writes `.drivers/manifests/duckdb.toml`, an ADBC driver manifest
with `name = 'DuckDB'`, `version = '2.0.1'`, the entrypoint `duckdb_adbc_init`, and the library's
path under `[Driver.shared]` `linux_amd64`. dbt looks for a driver named `duckdb` on
`ADBC_DRIVER_PATH` before it uses the one it downloads itself (spec 6.5).

`check_driver()` raises `DriverMismatch`, each message ending in "Run `make setup`.", when:

| Message starts with | Cause |
|---|---|
| `No DuckDB driver manifest at ...` | `.drivers/manifests/duckdb.toml` does not exist |
| `... is not a usable driver manifest` | The manifest is not TOML, or has no `[Driver.shared]` `linux_amd64` |
| `... names ..., which is missing` | The library file is gone |
| `... cannot be loaded as DuckDB` | The file is not a DuckDB shared library |
| `dbt would use DuckDB <x> (...) but Python uses DuckDB <y>` | The library's version differs from the `duckdb` package's |

To see the DuckDB that dbt really runs, with its settings:

```bash
uv run python -m mini_lakehouse.dbt_runtime show --inline "select version() as duckdb_version, current_setting('threads') as threads, current_setting('memory_limit') as memory_limit, current_setting('TimeZone') as tz"
```

Expect `v2.0.1`, `UTC`, and the threads and memory limit from `LAKEHOUSE_THREADS` and
`LAKEHOUSE_MEMORY_LIMIT`. DuckDB shows the limit in binary units, and a limit of `3GB` is
3 x 10^9 bytes: `tests/integration/test_dbt_runtime.py::test_dbt_uses_the_configured_threads_and_memory_limit`
checks that `1GB` shows as `953.6 MiB`.

## Configuration files

| File | What it sets |
|---|---|
| `dbt_project.yml` | Project and profile `mini_lakehouse`; `flags: use_catalogs_v2: true`; `+catalog_name: lake` for every model; `+schema: staging` and `+schema: marts` by folder |
| `profiles.yml` | Target `dev`: `type: duckdb`, `path: ":memory:"`, `schema: main`; `threads: 4` (dbt's own: how many models run at once); extensions `httpfs` and `iceberg`; DuckDB's `memory_limit` and `threads` from `env_var('LAKEHOUSE_MEMORY_LIMIT', '3GB')` and `env_var('LAKEHOUSE_THREADS', '4')` |
| `catalogs.yml` | The catalog `lake`: `type: iceberg_rest`, `table_format: iceberg`; under `config.duckdb`: the endpoint (behind the marker check), `warehouse: env_var('LAKEHOUSE_WAREHOUSE')` with no default, `authorization_type: NONE`, `access_delegation_mode: VENDED_CREDENTIALS` |
| `models/staging/_ghcn__sources.yml` | The source `raw`: `database: lake`, `schema: raw`, the five RAW tables |
| `models/staging/_staging.yml`, `models/marts/_marts.yml` | Descriptions and tests |
| `macros/` | `watermark`, `delete_tombstones`, `generate_schema_name` ([Macros](#macros)) |
| `tests/generic/is_between.sql` | The custom generic test |

dbt writes `target/` (the `manifest.json` Dagster reads, compiled SQL) and `logs/` (`dbt.log`,
`query_log.sql`). Both are git-ignored, so they are absent on a fresh clone.

Rules for these files:

- **Anything that varies comes from `env_var`, never `var`.** `dbt_project.yml` cannot see a `var`
  defined in its own `vars` block (spec [6.6](superpowers/specs/2026-11-30-mini-lakehouse-design.md#66-dbt-v2-dbt-oss-2011)).
- **`persist_docs` and `grants` stay off.** dbt's Iceberg guide says they fail on DuckDB Iceberg
  tables (read, not tried).
- **`generate_schema_name` keeps the schemas exactly `staging` and `marts`.** dbt's default would
  make them `main_staging` and `main_marts`.

## The models

All seven are `materialized='incremental'`, `incremental_strategy='merge'`, with a `unique_key`.

| Model | Grain and `unique_key` | Pattern | Reads | Partitioned by |
|---|---|---|---|---|
| `stg_ghcn__observations` | Station, day and element: `['station_id', 'obs_date', 'element']` | Watermark | `source('raw', 'ghcn_daily')` | `year(obs_date)`, post-hook |
| `stg_ghcn__stations` | Station: `station_id` | Difference, no tombstones | `raw.ghcn_stations`, `raw.ghcn_countries`, `raw.ghcn_states` | |
| `stg_ghcn__elements` | Element: `element` | Difference, no tombstones | `raw.ghcn_elements` | |
| `fct_daily_weather` | Station-day: `daily_weather_id` | Watermark over station-days, tombstones | `stg_ghcn__observations` | `year(obs_date)`, post-hook |
| `fct_station_month` | Station-month: `station_month_id` | Difference, tombstones | `fct_daily_weather` | |
| `dim_station` | Station: `station_id` | Difference, tombstones | `stg_ghcn__stations` | |
| `dim_element` | Element: `element` | Difference, tombstones | `stg_ghcn__elements` | |

The columns:

- **`stg_ghcn__observations`:** `station_id`, `obs_date`, `element`, `value` (`data_value::integer`,
  in NOAA's units), `measurement_flag`, `quality_flag`, `source_flag`, `obs_time`,
  `passed_quality_check` (`q_flag is null`), `is_deleted` (`_deleted_at is not null`),
  `_updated_at`.
- **`stg_ghcn__stations`:** `station_id`, `station_name` (trimmed), `latitude`, `longitude`,
  `elevation_m` (NOAA's -999.9 as NULL), `state_code`, `state_name` (from `raw.ghcn_states`),
  `country_code` (the first two characters of the station ID), `country_name` (from
  `raw.ghcn_countries`), `is_gsn`, `climate_network` (`HCN`, `CRN` or NULL), `wmo_id`,
  `is_deleted`. The joins ignore the countries' and states' `_deleted_at`
  ([postponed](postponed.md#smaller-items)).
- **`stg_ghcn__elements`:** `element`, `description`, `unit`, `scale`, `is_deleted`.
- **`fct_daily_weather`:** `daily_weather_id` (`station_id || '|' || obs_date`), `station_id`,
  `obs_date`, `tmax_c`, `tmin_c`, `prcp_mm` (value / 10.0), `snow_mm`, `snwd_mm` (value as is),
  `_updated_at` (the newest of the station-day's observations), `_is_deleted`. A value counts only
  if its observation is not deleted, passed NOAA's quality check, and is one of the five elements.
  A station-day exists while at least one value counts.
- **`fct_station_month`:** `station_month_id` (`station_id || '|' || month_start`), `station_id`,
  `month_start`, `avg_tmax_c`, `avg_tmin_c`, `total_prcp_mm`, `total_snow_mm` (integer),
  `days_with_tmax`, `days_with_tmin`, `days_with_prcp`, `days_with_snow`, `_is_deleted`. It reads
  only `fct_daily_weather` rows `where not _is_deleted`.
- **`dim_station`:** the columns of `stg_ghcn__stations` without `is_deleted`, plus `_is_deleted`;
  live stations only.
- **`dim_element`:** `element`, `description`, `unit`, `scale`, `_is_deleted`; live elements only.

`_is_deleted` is false on every mart row after a build; see [Tombstones](#tombstones).

## Patterns

dbt's merge updates every row it matches, changed or not (spec 6.6). So each model selects only the
rows it must write, and a second build with nothing changed writes no snapshot. Every model is one
of two kinds.

### Watermark models

`stg_ghcn__observations` and `fct_daily_weather` read only rows whose `_updated_at` is newer than
the newest they hold. The macro `watermark()` is
`(select coalesce(max(_updated_at), timestamptz '1900-01-01') from {{ this }})`.

- `stg_ghcn__observations` reads RAW rows `where _updated_at > {{ watermark() }}`.
- `fct_daily_weather` combines rows, so it first finds the station-days with an observation past
  its watermark (`touched`), then recomputes each of them from all its observations. A
  station-day with no value left becomes a tombstone, but only if the model holds that row
  (`held`, R11). The watermark is the newest `_updated_at` of the rows kept, so it does not move
  past a run whose only changes were deletions; without the `held` filter, every later run would
  write and delete the same tombstones again.
- In STAGING and MARTS, `_updated_at` is a `TIMESTAMP` holding UTC wall time (R20).
- Both assume the host's clock never goes back, and one writer at a time
  ([architecture.md](architecture.md#one-writer-at-a-time)).

### Difference models

The other five compute their whole result (`new`), then `except` what they already hold, so only
rows that differ are written.

- **Staging** (`stg_ghcn__stations`, `stg_ghcn__elements`) compares with every row of
  `{{ this }}`. RAW never loses a row, so neither does their result: no tombstones.
- **Marts** compare with their live rows only, `{{ this }} where not _is_deleted` (R22), and add a
  tombstone for each live row whose key is gone from the result (`current anti join new`).
- `fct_station_month` is a difference model because a removed station-day leaves no timestamp for
  a watermark to find. Its sums run on exact decimals: a sum of doubles depends on the order
  DuckDB's threads add the rows in, so an unchanged rebuild would rewrite rows that differ in the
  last digits.

### Tombstones

dbt's merge can update and insert, not delete. A mart writes each row to remove with
`_is_deleted = true`, and its post-hook `{{ delete_tombstones() }}` runs
`delete from {{ this }} where _is_deleted`. The merge and the delete are two commits:

- a reader between them sees the tombstones;
- a run that dies between them leaves them behind. The next run compares with live rows only, so a
  key that came back is written as live again, and the next delete removes only what is still a
  tombstone (`tests/integration/test_dbt_marts.py::test_a_leftover_tombstone_does_not_delete_a_live_row`);
- a model reading another mart filters `where not _is_deleted`, as `fct_station_month` does.

The mart tests assert that no row has `_is_deleted` true after their builds
(`assert_no_tombstones` in `test_dbt_marts.py`).

### Partitioning by post-hook

`stg_ghcn__observations` and `fct_daily_weather` run
`alter table {{ this }} set partitioned by (year(obs_date))` as a post-hook, which is safe to repeat
(spec section 15). The first build writes the whole table, one file, before the hook runs, so that
file is in partition spec 0, unpartitioned. Merge deletes against it could never be compacted, so
`make compact` rewrites such a table once into the default spec (R32;
[architecture.md](architecture.md#compaction-and-storage-growth)). Creating the table partitioned
from the start is [not tried yet](postponed.md#partitioning-dbt-tables-from-their-first-build).

## Macros

| Macro | What it does |
|---|---|
| `watermark()` | The newest `_updated_at` in `{{ this }}`, or 1900-01-01 for an empty table |
| `delete_tombstones()` | `delete from {{ this }} where _is_deleted`, for a mart's post-hook |
| `generate_schema_name(custom_schema_name, node)` | Overrides dbt's: a custom schema is used as written (`staging`, `marts`), without the target schema as a prefix |

## Tests

25 tests, all run by `dbt build` and shown in Dagster as asset checks:

| Model | Tests |
|---|---|
| `stg_ghcn__observations` | `not_null` on `station_id`, `obs_date` and `element` |
| `stg_ghcn__stations` | `not_null` and `unique` on `station_id`; `accepted_values` `[HCN, CRN]` on `climate_network`; `is_between` on `latitude` (-90 to 90) and `longitude` (-180 to 180) |
| `stg_ghcn__elements` | `not_null` and `unique` on `element` |
| `dim_station` | `not_null` and `unique` on `station_id` |
| `dim_element` | `not_null` and `unique` on `element` |
| `fct_daily_weather` | `not_null` and `unique` on `daily_weather_id`; `relationships` from `station_id` to `dim_station`; `is_between` on `tmax_c` and `tmin_c` (-90 to 60), `prcp_mm` (0 to 2000), `snow_mm` and `snwd_mm` (0 to 20000) |
| `fct_station_month` | `not_null` and `unique` on `station_month_id`; `relationships` from `station_id` to `dim_station` |

- `stg_ghcn__observations` has no `unique` test on its key. Duplicates are stopped earlier, by the
  sync's validation and the blocking RAW check `no_duplicate_live_keys`
  ([postponed](postponed.md#smaller-items)).
- `is_between` (`tests/generic/is_between.sql`) fails for every row below `min_value` or above
  `max_value`. NULLs pass; use `not_null` where a NULL is wrong.
- Generic test inputs go under `arguments:`, as in `_staging.yml` and `_marts.yml`.

Why the bounds are where they are:

| Bound | Reason |
|---|---|
| `tmax_c`, `tmin_c`: -90 to 60 | A physical range for air temperature in °C (spec 8.5, rule 6). It also catches a value left in NOAA's tenths: 30 °C stored as 300 would fail (reasoning). |
| `prcp_mm`: 0 to 2000 | Precipitation is never negative. A value left in tenths would exceed the bound once the real value passes 200 mm (reasoning). |
| `snow_mm`, `snwd_mm`: 0 to 20000 | Never negative; NOAA publishes these in mm already, so the bound only has to be wide. |
| `latitude` -90 to 90, `longitude` -180 to 180 | The ranges of the coordinates themselves |
| `climate_network` in `HCN`, `CRN` | The values the flag holds besides blank (NULL after staging); on the default years it held no others |

No test failed on the default years once the build had enough memory, and no bound was changed.
The lowest and highest values found are in
[measurements](measurements.md#test-bounds-against-real-data).

## Writing or changing a model

1. **Start from an existing model of the same kind.** A mart's config block, as in
   `dim_station.sql`:

   ```sql
   {{
       config(
           materialized='incremental',
           incremental_strategy='merge',
           unique_key='<key column, or a list>',
           post_hook="{{ delete_tombstones() }}"
       )
   }}
   ```

   The post-hooks differ by model: a mart has `delete_tombstones()`; a model partitioned after its
   first build adds `alter table {{ this }} set partitioned by (year(obs_date))`
   (`fct_daily_weather` has both, as a list; `stg_ghcn__observations` only the partitioning one);
   the other staging models have none. No `table`, no `view`, no
   `CREATE OR REPLACE` on Iceberg: `table` is DROP, CREATE, INSERT, which is not atomic and loses
   the table's history; `view` fails here; `CREATE OR REPLACE` does not work on Iceberg tables
   (spec sections 6.4 and 6.6).
2. **Select only the rows to write**: a watermark (`where _updated_at > {{ watermark() }}`) or a
   difference (`new except current`). Both sides of an `except` must list the same columns in the
   same order.
3. **In a mart, write deletions as tombstones** (`_is_deleted = true`), compare with
   `{{ this }} where not _is_deleted`, and read other marts `where not _is_deleted`.
4. **Cast to the type dbt-oss stores.** A BIGINT expression is stored as a 32-bit INTEGER (M3), so
   cast to `integer` and say so. Whether a model can store a 64-bit column at all was not checked.
   Sum on decimals where an unchanged rebuild must produce equal values.
5. **Test it:** `unique` and `not_null` on the key, `relationships` to the dimensions, and
   `is_between` or `accepted_values` where a range or set is known. Then add integration tests
   that a second build with nothing changed writes nothing, and that a change writes only the rows
   it should ([Checking that a build writes nothing](#checking-that-a-build-writes-nothing);
   [development.md](development.md#add-or-change-a-dbt-model)).
6. **Keep the names.** Renaming a model, the source or a `+schema` changes the Dagster asset key and
   breaks the lineage from RAW ([architecture.md](architecture.md#assets-and-lineage)).

### Adding a column to a model

The next plain build fails, because the merge names a column the table does not have. Seen on
this stack, in dbt's log, when a column `tavg_c` was added to `fct_daily_weather`:

```
Binder Error: Table "fct_daily_weather" does not have a column with name "tavg_c"
```

Rebuild the model and everything downstream of it with a full refresh:

```bash
uv run python -m mini_lakehouse.dbt_runtime build --full-refresh --select fct_daily_weather+
```

### `--full-refresh`

`make full-refresh` runs `build --full-refresh` on every model. For each model, dbt inserts the
whole result into `<model>__dbt_tmp`, renames the live table to `<model>__dbt_backup`, renames the
new one into place, runs the post-hooks, and drops the backup (seen in `dbt_project/logs/dbt.log`;
[measurements](measurements.md#dbt-build---full-refresh-on-the-test-fixture)). So:

- the model's snapshot history starts again. dbt drops the old table through DuckDB 2.0.1, which
  asks the catalog for no purge, so the old table's folder stays in the store until
  `make reclaim ARGS=--apply` ([operations.md](operations.md#reclaiming-dead-folders); reasoning
  from DuckDB's drop, not checked after a full refresh);
- a partitioned model's new file is in partition spec 0 again, so the next `make compact` rewrites
  that table once more (reasoning, [postponed](postponed.md#partitioning-dbt-tables-from-their-first-build));
- a first build is a plain insert and fast, while merging is slow per row: that is why a full
  refresh is the way to rebuild after a large backfill.

It has run only on the test fixture, not on the default years.

## dbt-oss 2.0.11 on this stack

Behaviour that differs from what dbt's docs or habit suggest. "Run" means tried on this stack;
"read" means taken from documentation.

| What | What happens | Where it is recorded |
|---|---|---|
| dbt-oss's own DuckDB | It downloads a DuckDB 1.5.4 driver, whose row deletes DuckDB 2.0.1 cannot read. Fixed with the driver manifest. | spec 6.5 (run) |
| `materialized='table'` | `DROP TABLE IF EXISTS`, `CREATE TABLE`, `INSERT`: not atomic, history lost | spec 6.6 (run) |
| `materialized='view'` | Fails: dbt creates a temporary view and cannot rename it, after dropping the table of the same name | spec 6.6 (run); [postponed](postponed.md#staging-models-as-views-in-the-catalog) |
| Incremental `merge` | Updates every matched row, changed or not; a list as `unique_key` works | spec 6.6 (run) |
| `merge_update_condition`, `merge_clauses` | Rejected as unknown keys. `merge_exclude_columns` works. | spec 6.6 (run); [postponed](postponed.md#simpler-dbt-merges) |
| `var` in `dbt_project.yml` | Not visible there; `env_var` works, also in `catalogs.yml` | spec 6.6 and 15 (run) |
| `persist_docs`, `grants` | Fail on DuckDB Iceberg tables | spec 6.6 (read) |
| `TIMESTAMPTZ` columns | Stored as `TIMESTAMP`, converted in the process's zone; DuckDB's `TimeZone` setting does not change that. Fixed with `TZ=UTC`. | R20 (run) |
| A BIGINT expression | Stored as a 32-bit INTEGER. `test_dbt_marts.py::test_dbt_stores_bigint_results_as_32_bit_integers` fails if a new version keeps BIGINT. | M3 (run) |
| `dbt seed` | Rewrites the seed on every build, so an unchanged build writes snapshots. The element list is a RAW table instead. | R19 (run) |
| A first build | One statement, one file, in partition spec 0 if the table is partitioned afterwards | R32 (run) |
| `--full-refresh` | Rebuilds into a new table and swaps it in ([`--full-refresh`](#--full-refresh)) | [measurements](measurements.md#dbt-build---full-refresh-on-the-test-fixture) (run) |
| dbt v2 in Dagster | Dagster's docs call it a preview. Row counts are unavailable. | spec 6.7 (read) |

## Checking that a build writes nothing

A build with nothing new must write no snapshot. Compare every table's latest snapshot ID before
and after:

```python
from mini_lakehouse.lakehouse import connect, latest_snapshot_id
from mini_lakehouse.settings import Settings


def snapshots():
    con = connect(Settings.from_env())
    tables = [
        f"lake.{schema}.{name}"
        for schema, name in con.sql(
            "select table_schema, table_name from information_schema.tables "
            "where table_catalog = 'lake'"
        ).fetchall()
    ]
    result = {table: latest_snapshot_id(con, table) for table in tables}
    con.close()
    return result


before = snapshots()
# ... run the build here, e.g. uv run python -m mini_lakehouse.dbt_runtime build
assert snapshots() == before
```

To count the rows a change wrote into a table, note its newest sequence number before the build,
then sum the data rows added after it. A tombstone counts: the merge writes it before the post-hook
deletes it. A compaction's rewrite counts too.

```sql
select max(sequence_number) from iceberg_snapshots(lake.marts.fct_daily_weather)
```

```sql
select coalesce(sum(record_count), 0) as rows_written
from iceberg_metadata(lake.marts.fct_daily_weather)
where status = 'ADDED' and content = 'DATA' and manifest_sequence_number > <the sequence number>
```

The integration tests assert the first for every model
(`test_dbt_staging.py::test_second_build_without_changes_writes_nothing`,
`test_dbt_marts.py::test_second_build_without_changes_writes_no_rows`) and the second for the
marts (`rows_written_since` in `test_dbt_marts.py`;
[development.md](development.md#how-the-tests-assert-writes-nothing)).
