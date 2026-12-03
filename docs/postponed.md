# Postponed work

Things deliberately left out of the first version, kept here for future consideration. Each entry
says why it waits and what is already known. Nothing here is committed to, and the order is not a
priority order except for the first entry.

Facts marked "run" were tested: in the throwaway spike on 2026-11-30, or during the build where a
later date says so. Facts marked "read" come from documentation or source code and were not
tested.

## Dashboard

A page or BI layer on top of the MARTS tables: something a visitor from the CV or website can look
at without running anything.

- **Why it waits:** the first version is the pipeline itself. Postponed by Emre on 2026-11-30.
- **Known:** nothing in the architecture has to change for it. The marts are ordinary Iceberg
  tables, readable by DuckDB through the catalog. No dashboard tool has been evaluated yet.
- **First follow-up** once the first version is done.

## STAGING and MARTS over the full history

The first version loads the full history (1750 to 2026, roughly 3 billion rows) into RAW, but
builds and measures the dbt models for 2024 to 2026 only.

- **Why it waits:** every measurement so far is one year. Decided by Emre on 2026-12-01.
- **Known:** it needs fact tables partitioned by year, rebuilds that work year by year (a single
  statement may outlast the one-hour credentials), and roughly 35 to 40 GB of disk, estimated
  from the 2025 numbers.
- **Known (run, 2026-12-02):** RAW holds the full history in a second warehouse,
  `lakehouse_full`: 3,260,473,317 rows, 10.0 GB, loaded in 48 minutes (`docs/measurements.md`).
  On the default years, STAGING took about the same space as RAW and MARTS 1.5 times as much.
  The default build already needs about 3 GiB for DuckDB; the test that set that floor groups
  every key of `fct_daily_weather`, so it should need more with more rows (reasoning, not
  measured).

## Snapshot expiry and orphan-file cleanup

Removing old table versions and the files only they point to.

- **Why it waits:** a non-goal of the first version (design spec, section 2), and no tool in this
  stack deletes the files. Expiring snapshots alone frees no space and gives up time travel.
- **Known (run):** PyIceberg 0.12.0 expired snapshots through Lakekeeper (5 down to 1) and the
  table stayed readable, but the files stayed in the store: 9 files and 516 MB were still there
  20 minutes later, of which the table referenced 1 file and 126 MB.
- **Known (run, 2026-12-02): DuckDB 2.0.1 can expire snapshots, and that frees nothing either.**
  This entry used to say "DuckDB 2.0.1 has no expiry function" (read in the docs). The iceberg
  extension that DuckDB 2.0.1 installs (build `f979b5b28a`, 2026-11-18) has
  `iceberg_expire_snapshots('catalog.schema.table', older_than => <timestamp>, retain_last => <n>,
  snapshot_ids => [<id>, ...])`, which returns `deleted_snapshots` and `retained_snapshots`. In a
  throwaway warehouse, on a table with five snapshots (two inserts, an update, a delete, then a
  rewrite of every file):
  - `retain_last => 1` alone removed nothing: `(0, 5)`. Without `older_than`, the cutoff is now
    minus the table property `history.expire.max-snapshot-age-ms`, 5 days by default (read in the
    extension's `expire_snapshots_planner.cpp`), and these snapshots were seconds old.
  - `older_than => <now>, retain_last => 1` removed 4 of the 5: `(4, 1)`. Reading a removed
    snapshot with `AT (VERSION => ...)` then failed with "Could not find snapshot with id". The
    table's current rows were unchanged.
  - All six Parquet files stayed in the store, five of them referenced only by the removed
    snapshots (three data files, two delete files), and were still there five minutes later. The
    call added one metadata file. The extension only commits a `remove-snapshots` update to the
    catalog (read in `expire_snapshots_operator.cpp`), and Lakekeeper 0.15.1 deleted nothing.
- **Known (read):** Lakekeeper's snapshot expiry and orphan-file removal are part of its paid
  edition.
- **Known (run):** a table's vended credentials can list, read and write the table's own folder,
  so a custom cleanup is possible.
- **What a cleanup would do (reasoning, not tried):** list a table's folder, subtract every file
  that a remaining snapshot or the current metadata still references, and delete the rest, after
  a grace period so that a commit in flight keeps its new files. Expiring snapshots first makes
  the difference larger. `EXERCISES.md` has this as its last exercise.
- **Consequence until then:** storage only grows. Compaction leaves the files it replaces behind.
  So do dropped tables and deleted warehouses (next entry).

## Files of dropped tables and deleted warehouses

- **Known (run, 2026-12-02):** `DROP TABLE` through DuckDB, on a warehouse with Lakekeeper's hard
  delete profile, removes the table from the catalog and leaves every file. The first, failed
  default load's tables were dropped, and their 1,165,213,657 bytes are still in the bucket
  under `warehouse/` (`docs/measurements.md`). Deleting a warehouse leaves its folder too: the
  integration tests' `test_<hex>/` folders held 33,658,876 bytes before the default load.
- **Not investigated:** whether DuckDB asks the catalog to purge on drop, and whether Lakekeeper
  0.15.1 would then delete the files.
- **Until then:** remove such a folder by hand, as a separate visible step that names it, for
  example `fs.rm -r /buckets/lakehouse/test_<hex>` in `docker compose exec seaweedfs weed shell`
  (not run during the build).

## Partitioning dbt tables from their first build

- **Why it matters:** `stg_ghcn__observations` and `fct_daily_weather` are partitioned by a dbt
  post-hook, which runs after the first build has written the whole table as one unpartitioned
  file in partition spec 0. The rewrite in DuckDB 2.0.1 would never apply the merge deletes
  against that file, so `make compact` rewrites such a table once, every file, into the default
  spec. On the default years that copied both tables: the volume grew by 847,142,452 bytes, and
  the old files stay (`docs/measurements.md`).
- **Known (run, 2026-12-02, on the test fixture in a throwaway warehouse):** `--full-refresh`
  inserts into a new `<model>__dbt_tmp` table, swaps it in by renaming, and drops the old table.
  The rebuilt `fct_daily_weather` had one snapshot and its one data file in spec 0 again. So the
  next `make compact` copies such a table again (reasoning from the rule above, not run).
- **Not tried:** creating the table partitioned before dbt's first insert, for example in a
  pre-hook, or a partitioning option in dbt-oss 2.0.11's DuckDB adapter.

## Authentication and authorization on the catalog

- **Why it waits:** it needs an identity provider, which is a project of its own.
- **Known (run):** Lakekeeper runs without authentication and logs that this is not suitable for
  production. The first version binds every port to loopback only.
- **Known (read):** DuckDB attaches to an authenticated Lakekeeper with an OAuth2 secret.

## A second query engine

Reading or writing the same tables from another engine, to show that the format is open.

- **Known (run):** PyIceberg 0.12.0 read every table in the spike through vended credentials,
  including ones DuckDB 2.0.1 refused (see the design spec, section 6.5).

## NOAA's daily diff files as a change feed

NOAA publishes `superghcnd_diff_<from>_to_<to>.tar.gz` files on its NCEI server with the inserts,
updates and deletes between two dates.

- **Why it waits:** a second source and file format, and a missed diff means re-seeding.
- **Known (run):** 3,555 diff files were listed on 2026-11-30, the oldest from 2015-09-15. The
  newest ones stepped two days at a time. Their content was not inspected.

## Skipping unchanged years by checksum

- **Why it waits:** the daily sync works without it; this would only save the time spent comparing
  years that did not change (40 to 66 s for each unchanged year, `docs/measurements.md`).
- **Known (run):** NOAA rewrote 14,282 of its 14,292 yearly Parquet files on 2026-11-30, including
  the year 1950, so timestamps say nothing. The ETags are plain MD5 values.
- **Known (run, 2026-12-03):** the listing saved on 2026-11-30 (before that day's republish was
  over) was compared with a listing taken on 2026-12-03 01:47 UTC, whose newest file is dated
  2026-12-01 10:25.
  - **Names:** a republish writes new file names. Only 10 of the 14,292 keys survived, all from
    2025-01-14, so a per-key comparison finds nothing.
  - **Content:** comparing each year's sorted (element, ETag) pairs instead, 256 of the 265 years
    were identical. The 9 that changed were 1972, 1976, 2003, 2004, 2010, 2021, 2024, 2025 and
    2026: old years do change too.
  - **Consequence:** a per-year fingerprint built from the listing (no file is read) would let the
    sync skip about 96% of years on a day like this. It must be built from ETags grouped by year
    and element, never from file names or timestamps.
  - The 2026-11-30 listing was deleted with the spike on 2026-12-03; the comparison above is its
    record.

## Iceberg format version 3

- **Why it waits:** version 2 is the default and what the whole spike ran on.
- **Known (run):** DuckDB 2.0.1 created a version 3 table and wrote a deletion vector for a delete.

## Staging models as views in the catalog

- **Known (run):** DuckDB 2.0.1 creates Iceberg views in Lakekeeper, but dbt builds a view under
  a temporary name and renames it, and renaming a view is not supported in Iceberg catalogs.

## Simpler dbt merges

- **Known (run):** dbt v2 (dbt-oss 2.0.11) rejects `merge_update_condition` and `merge_clauses`
  on DuckDB. The first version works around this in the model SQL and with hooks. Revisit when
  dbt supports them.

## Dagster as an always-on service

- **Why it waits:** the first version runs Dagster on demand with `dg dev`, as `weather-pipeline`
  does, so schedules fire only while it is up.
- **Known:** running it in Compose would also make the store's endpoint name a non-issue, since
  every client would then be inside the Compose network.

## Runs that outlast their storage credentials

- **Why it waits:** no run of the first version has needed it. The full history loads year by
  year, and its longest run took 48 minutes.
- **Known (run, 2026-12-02):** a vended session token is valid for 3,600 seconds from when it is
  issued (its `exp` minus `iat`; `tokenDuration` is `1h` in `compose.yaml`). The catalog reuses
  tokens: two separate processes loading the same tables at 07:16 UTC both got the tokens issued
  at 06:49:46 UTC, with 33.7 minutes left. So a run can start with much less than an hour.
- **Not tested:** what DuckDB does when the token expires during a statement, and when the
  catalog issues a new token instead of a cached one.

## Smaller items

- **A `unique` test on `stg_ghcn__observations`' key.** It has `not_null` on its three key
  columns and no `unique` test (the design spec, section 8.5, asks for one; the plan left it
  out). Duplicate keys are stopped earlier: the sync rejects them in the source, and the RAW check
  `no_duplicate_live_keys` runs after every sync. It is a blocking check: a failure fails the
  run (the sync's commit stays), so `make load` stops before dbt. Such a test would group all
  104 million keys; the 35-million-key test on `fct_daily_weather` already set the memory floor
  (reasoning, not measured).
- **Per-year asset checks.** The two RAW checks run once per run and pass only if every year in
  it passes, with per-year detail in their metadata. Partitioned asset checks are a preview
  feature in Dagster 1.13.31.
- **A range run that fails part-way.** Each year is its own commit, so the years before the
  failure stay loaded, but Dagster records no materialization for them (seen on 2026-12-02 when
  a backfill stopped at 1751). `make backfill-all` stops at the first range that fails.
- **Retries for the dbt asset.** It has no retry policy, so a network error during `dbt build`
  fails the run, and the run has to be started again. A retry would also repeat failing tests.
- **`make load` while `make dev` is running.** The writer lock keeps them from writing to the
  lakehouse at the same time, but both then use `.dagster_home`'s storage at once. Not tried.
- **Schema migration runner.** The first version demonstrates schema evolution in a test and has
  no tool for applying schema changes to existing tables.
- **More reference data.** `ghcnd-inventory.txt` (which station has which element, and for which
  years) is not loaded.
- **Other host platforms.** The pipeline is developed and tested on Linux x86-64 only.
- **A newer SeaweedFS.** The first version pins 4.36, the release Lakekeeper's own tests use.
  4.56 was current on 2026-11-30 and is untested.
- **Garage as the object store.** It passed every spike check with 7 to 28 MiB of memory, but it
  has no STS, so engines would hold a long-lived storage key.
- **Lakekeeper's built-in SQL console.** It needs vended credentials (now available) and a CORS
  policy on the bucket. Not tried.
- **Retries that cannot help (final review, M5).** The RAW assets' retry policy (three
  retries, from 10 s) retries every error except `SourceError` and `DeleteGuardError`. So a
  DuckDB `ConversionException` or `BinderException`, which a retry cannot fix, is retried three
  times, and so is the writer lock's `TimeoutError`, which comes after 10 minutes of waiting:
  up to 40 minutes before the run fails. Known from the code (`defs/ingestion.py`,
  `lakehouse.writer_lock`), not run.
- **`run_dbt` buffers dbt's output (M10).** It captures stdout and stderr and prints them when
  dbt exits, so `make full-refresh` shows nothing until it ends. Dagster's dbt asset streams its
  events and is not affected.
- **The source is read several times per changed sync (M11).** `validate_source` reads the
  year's files for its row count, null keys, distinct keys and scope checks, then
  `compute_changes` reads them again for the change set and the source count, and the `MERGE`
  reads the temporary `_changes` table. Over NOAA's bucket each read is a download; DuckDB's
  HTTP cache was not checked. Reading the year once into a temporary table would cost disk or
  memory instead. Not measured.
- **The per-year `MERGE` has no predicate on the target's year (M15).** It joins `_changes`
  with the whole table on the key. Whether DuckDB prunes the other partitions of a 265-year
  table was not measured: the full history was loaded through the insert path, which runs no
  `MERGE`.
- **Withdrawn countries and states keep naming stations.** `stg_ghcn__stations` joins
  `raw.ghcn_countries` and `raw.ghcn_states` without looking at their `_deleted_at`, so a code
  NOAA withdraws still supplies its name to the stations that use it. Known from the model, not
  seen in NOAA's data.
- **The compaction check models DuckDB 2.0.1's planner, and two cases differ (final review).**
  `maintenance.partition_files` groups every file of an older spec into one group, and counts a
  partition's delete files as reachable when the rewrite will choose that partition. The
  planner may group files of older partitioned specs by their own partition values, and a data
  file of 384 to 921.6 MiB is not a candidate, so the delete files against it stay while its
  partition's small files are merged: the check would then start a round that leaves them, every
  week. Neither happens today: the only older spec so far was unpartitioned, and the largest
  data file in the main warehouse is 177,920,981 bytes. Known from the planner's source
  (`rewrite_data_files_planner.cpp`); re-derive both on any DuckDB upgrade.
- **Compacting a lone data file with delete files.** DuckDB 2.0.1's `iceberg_rewrite_data_files`
  picks files by size only, so a partition with one data file keeps its delete files. Reads stay
  correct (merge-on-read applies them); `needs_compaction` does not count them, so the weekly
  job does not run for nothing. Run on 2026-12-02 in a throwaway warehouse; the extension's
  source gained `delete_file_threshold` and `delete_ratio_threshold` on 2026-11-26, after the
  build that DuckDB 2.0.1 installs (2026-11-18), which rejects both. This does not cover files
  written before a table was partitioned (a dbt first build): the rewrite groups all of those
  together and would pick them by size only, so `make compact` rewrites such a table once, every
  file, into its current partition spec.
