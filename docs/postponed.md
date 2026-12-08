# Postponed work

Things deliberately left out of the first version, kept here for future consideration. Each entry
says why it waits and what is already known. Nothing here is committed to, and the order is not a
priority order except for the first entry. Spark, added later as a second engine, settled some
entries in part; each says what is now done and what is still open.

Facts marked "run" were tested: in the throwaway spike on 2026-11-30, in the Spark spike on
2026-12-05 ([the Spark spec](superpowers/specs/2026-12-05-spark-second-engine-design.md), section
6), or during a build where a later date says so. Facts marked "read" come from documentation or
source code and were not tested.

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
- **Known (run, 2026-12-06): monthly figures over the full history exist, from Spark.** The
  climate job builds `climate.station_month`, with `fct_station_month`'s figures, and 1991 to
  2020 normals, in the warehouse `lakehouse_climate`: 39,185,918 station-months and 978,101
  normals in 1 h 20 min 18 s. The same aggregation in DuckDB took 5 min 20 s one year at a
  time, and ran out of memory at 3 GB as one statement for all years
  ([measurements](measurements.md#the-same-job-in-duckdb)). So at the default 3 GB, a DuckDB
  rebuild over the full history would likely have to work year by year, as this entry assumed
  (reasoning: that run was the climate aggregation, not dbt's models). One statement with fewer
  threads or more memory was not tried.
- **Still open:** the dbt models themselves over the full history. They are not rebuilt in
  PySpark: two implementations of every model would have to stay in step (decided by Emre on
  2026-12-05).

## Snapshot expiry and orphan-file cleanup

Removing old table versions and the files only they point to.

- **Done, with Spark (2026-12-06).** `make maintain` runs Iceberg's `expire_snapshots` and
  `remove_orphan_files` procedures in a Spark container, after an audit that predicts which data
  and delete files expiry will free. The weekly schedule `weekly_spark_maintenance` runs the same
  ([architecture.md](architecture.md#snapshot-expiry-and-orphan-files)). On a practice warehouse
  with the default years, the audit predicted 6 files and 1,227,868,813 bytes, and the applied
  run freed exactly those ([measurements](measurements.md#maintenance-on-a-practice-warehouse)).
- **Done on `lakehouse`, once, by hand (2026-12-06).** On the owner's word, a one-off expiry of
  `marts.fct_daily_weather` and `staging.stg_ghcn__observations`, keeping one snapshot each,
  freed exactly the 2 files, 839,567,050 bytes, that its audit predicted: their first builds'
  files. `raw.ghcn_daily` kept its 36 snapshots
  ([measurements](measurements.md#the-steps-on-lakehouse-and-the-rest-of-the-bucket-2026-12-06-to-2026-12-08)).
- **Still open:**
  - **The default retention on `lakehouse`** has freed nothing there by itself, and would free
    no data file yet ([README](../README.md#known-limitations)). It runs once the owner switches
    on the weekly schedule.
  - **Not run:** maintenance with the default retention on a warehouse that daily refreshes have
    written to for more than 7 days.
  - **Not seen:** orphan removal removing a file on real data. It ran on the practice warehouse
    and on the two tables expired on `lakehouse`, and found none
    ([measurements](measurements.md#not-measured-on-2026-12-06)).
- **Why it waited** in the first version: a non-goal (design spec, section 2), and no tool in
  that stack deleted the files.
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
  - Those files are orphans afterwards. Spark's orphan removal takes them: in the integration
    tests, the files DuckDB's expiry cut loose in `stg_ghcn__observations`
    (`tests/integration/test_spark_maintenance.py::test_maintenance_deletes_exactly_what_the_audit_predicted`).
- **Known (read):** Lakekeeper's snapshot expiry and orphan-file removal are part of its paid
  edition.

## Files of dropped tables and deleted warehouses

- **Done (2026-12-06): `make reclaim`** has the catalog delete them, with no storage key
  ([operations.md](operations.md#reclaiming-dead-folders)). It registers a dead folder's newest
  metadata file as a table, checks that the table's location is that folder, and drops it with
  purge. A deleted warehouse's folders are reclaimed the same way, in a warehouse of that name
  created for the purpose and deleted afterwards. It refuses a warehouse with nested namespaces,
  whose tables it would not see.
  Tests: `tests/integration/test_reclaim.py::test_a_table_dropped_by_duckdb_is_found_and_reclaimed`
  and `::test_a_deleted_warehouses_folder_is_reclaimed`.
- **Answered (run, 2026-12-05 and in the tests):** this entry said it was not investigated whether
  DuckDB asks the catalog to purge on drop, and whether Lakekeeper 0.15.1 would then delete the
  files. DuckDB 2.0.1 asks for no purge (`purgeRequested=false`; the catalog's audit log records
  `"purge":false`). Lakekeeper deletes a dropped table's whole folder when the drop asks for a
  purge or carries no purge flag (Spark spec, section
  [6.6](superpowers/specs/2026-12-05-spark-second-engine-design.md#66-dropped-tables-and-the-catalogs-purge);
  `test_reclaim.py::test_duckdbs_drop_asks_for_no_purge_and_the_catalogs_does`). The integration
  tests' teardown now drops every table with purge, and a session leaves no file
  ([measurements](measurements.md#a-test-session-leaves-no-file-2026-12-08)).
- **Done, in the real bucket (2026-12-06 to 2026-12-08).** On the owner's word, the reclaim freed
  the 11 dead folders of `lakehouse`, 1,165,213,657 bytes (the tables of the first, failed
  default load), and the 120 folders of deleted warehouses, 98,125,044 bytes. Afterwards the
  bucket held the folders of the three warehouses and nothing else
  ([measurements](measurements.md#the-steps-on-lakehouse-and-the-rest-of-the-bucket-2026-12-06-to-2026-12-08)).
- **Known (run, 2026-12-07): a reclaim stopped from outside leaves its work half done.** The first
  run over the deleted warehouses was stopped while the machine was short of memory. One
  warehouse it had made for the purpose was still there, with an empty namespace `reclaim` and 25
  dead folders, and was finished by hand
  ([operations.md](operations.md#reclaiming-dead-folders), "Left for removal by hand").
- **By hand** only for a dead folder with no metadata file, which the catalog cannot register: a
  separate, visible step that names it, such as `fs.rm -r <path>` in
  `docker compose exec seaweedfs weed shell`, after `fs.du <path>`.

## Partitioning dbt tables from their first build

- **Why it matters:** `stg_ghcn__observations` and `fct_daily_weather` are partitioned by a dbt
  post-hook, which runs after the first build has written the whole table as one unpartitioned
  file in partition spec 0. The rewrite in DuckDB 2.0.1 would never apply the merge deletes
  against that file, so `make compact` rewrites such a table once, every file, into the default
  spec. On the default years that copied both tables: the volume grew by 847,142,452 bytes, and
  the old files stay until maintenance expires the older snapshots (`docs/measurements.md`).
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

- **Done, with Spark (2026-12-06), for two jobs.** Spark 4.1.4 with Iceberg 1.12.0 reads the
  tables DuckDB wrote, commits snapshot expiry on them, and writes the climate job's tables, which
  DuckDB reads ([README](../README.md#what-spark-does-here-and-what-it-does-not)).
  Tests: `tests/integration/test_spark_session.py::test_spark_reads_what_duckdb_wrote_with_no_storage_key`,
  `test_spark_maintenance.py::test_duckdb_reads_the_same_rows_and_only_kept_snapshots`,
  `test_spark_climate.py::test_station_month_equals_dbts_month_fact`.
- **Known (run):** PyIceberg 0.12.0 read every table in the spike through vended credentials,
  including ones DuckDB 2.0.1 refused (see the design spec, section 6.5).
- **Known (run, in the Spark spike):** Spark's merge-on-read `DELETE` and `UPDATE` on a table
  DuckDB made, and DuckDB's on a table Spark made, each read back the same rows in the other
  engine (Spark spec, section
  [6.3](superpowers/specs/2026-12-05-spark-second-engine-design.md#63-reading-and-writing-across-the-two-engines)).
- **Not run:** a copy-on-write `MERGE` in Spark that rewrites a data file that carries a delete
  file DuckDB wrote. In the tests, the climate job's `MERGE` ran next to such a file without
  rewriting it (Spark spec, section
  [19](superpowers/specs/2026-12-05-spark-second-engine-design.md#19-changes-during-the-build)).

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

- **Why it waits:** no DuckDB run has needed it. The full history loads year by year, and its
  longest run took 48 minutes.
- **Known (run, 2026-12-06): Spark runs did.** Both runs of the climate job took about 80
  minutes, longer than a token lives, with no storage error
  ([measurements](measurements.md#the-climate-job-over-the-full-history)). In the Spark spike, a
  table object held past its tokens' lifetime still read and deleted with Iceberg's default
  settings, and got 403 from SeaweedFS with credential refresh switched off: so the store
  enforces the expiry and Iceberg refreshes (Spark spec, section
  [6.8](superpowers/specs/2026-12-05-spark-second-engine-design.md#68-credentials-that-expire-running-cost-and-the-batch-job)).
- **Known (run, 2026-12-02):** a vended session token is valid for 3,600 seconds from when it is
  issued (its `exp` minus `iat`; `tokenDuration` is `1h` in `compose.yaml`). The catalog reuses
  tokens: two separate processes loading the same tables at 07:16 UTC both got the tokens issued
  at 06:49:46 UTC, with 33.7 minutes left. So a run can start with much less than an hour.
- **Not tested:** what DuckDB does when the token expires during a statement, and when the
  catalog issues a new token instead of a cached one. In Spark, a task running across the moment
  its credentials expire, as opposed to a job that runs longer than their lifetime.

## Compaction with Spark

- **Why it waits:** compaction stays with DuckDB (Spark spec, section 5). Its code, tests and
  docs are a showcased part, and expiry already frees what a rewrite replaces.
- **Known (run, in the Spark spike):** Iceberg's `rewrite_data_files` in Spark takes what DuckDB
  2.0.1's rewrite lacks: a `where` on one partition, and a choice of files by their delete files
  (the options `delete-file-threshold` and `remove-dangling-deletes`). On the fixture it rewrote
  `fct_daily_weather`'s 2025 partition and `fct_station_month`; DuckDB read the same rows, an
  unchanged sync and build wrote no snapshot, and a real change afterwards built and passed
  dbt's tests (Spark spec, section
  [6.3](superpowers/specs/2026-12-05-spark-second-engine-design.md#63-reading-and-writing-across-the-two-engines)).
  So it could also rewrite a lone data file that has delete files ("Compacting a lone data file
  with delete files", below): reasoning from the option, not run. Not run on real data either.

## Spark Connect

A Spark Connect server in a limited container, with the thin `pyspark-client` on the host: one
test runner instead of two.

- **Why it waits:** it was approach C of the Spark spec (section
  [4.1](superpowers/specs/2026-12-05-spark-second-engine-design.md#41-how-spark-runs-and-how-the-pipeline-drives-it)),
  not chosen. It is an unauthenticated port that runs code, and a server that holds memory while
  idle. It gives no access to the JVM, which `remove_recent_orphans` needs for Iceberg's Action
  API.
- **Known (read, and run as a dry install):** `pyspark-client` 4.1.4 is a small package and
  resolves against this project's pins (`uv pip install --dry-run`). Nothing else was run: one
  server for several warehouses was not tried.

## The climate job as a Dagster asset

- **Why it waits:** its input is `lakehouse_full`, whose runs live in a Dagster instance of their
  own (`.dagster_homes/lakehouse_full`), and it runs about 80 minutes. So it runs on demand,
  with `make climate` (Spark spec, section 11).
- **Known:** the job writes only what changed, so a scheduled run after an unchanged
  `lakehouse_full` writes nothing, but still takes as long as a first run
  ([measurements](measurements.md#the-climate-job-over-the-full-history)).

## Vacuuming on a schedule

- **Why it waits:** a non-goal of the Spark work (Spark spec, section 2). The volumes hold every
  warehouse's files, `lakehouse_full`'s included, so the owner runs the vacuum by hand
  ([operations.md](operations.md#disk-space-and-the-vacuum)).
- **Known (run, 2026-12-06):** the disk bytes fall only after a vacuum. The owner's vacuum, which
  needs the shell's `lock`, freed 1,259,175,535 bytes. SeaweedFS vacuumed two volumes by itself,
  14 minutes after a large delete, with nobody running a command
  ([measurements](measurements.md#disk-space-the-vacuum)).
- **Known (run, 2026-12-06 to 2026-12-08):** it did again after the reclaim on `lakehouse`: 9
  minutes later, and three more times on 2026-12-07. Nobody ran a vacuum, and the disk bytes went
  from 13,846,062,445 to 12,098,206,627
  ([measurements](measurements.md#the-steps-on-lakehouse-and-the-rest-of-the-bucket-2026-12-06-to-2026-12-08)).
- **Known (run, read only, in the Spark spike):** this `weed mini` logs "Vacuum plugin worker
  connected, disabling master automatic vacuum".
- **Not known:** whether SeaweedFS's own vacuum always follows a large delete, and how soon.

## DuckDB's drop asking for no purge

- **Why it matters:** a table dropped with DuckDB 2.0.1 keeps its folder and every file in it.
  So, by reasoning, does the old table that dbt's `--full-refresh` drops through DuckDB.
  `make reclaim` frees such folders afterwards.
- **Known (run):** DuckDB 2.0.1's `DROP TABLE` sends `purgeRequested=false`. Lakekeeper deletes
  the folder when the drop asks for a purge
  (`tests/integration/test_reclaim.py::test_duckdbs_drop_asks_for_no_purge_and_the_catalogs_does`;
  Spark spec, section
  [6.6](superpowers/specs/2026-12-05-spark-second-engine-design.md#66-dropped-tables-and-the-catalogs-purge)).
  Spark's plain `DROP TABLE` and its `DROP TABLE ... PURGE` both left an empty folder in the
  spike.
- **Not checked:** whether DuckDB's iceberg extension has, or will have, a way to ask for a purge
  on drop. Dropping through the catalog with purge, as `purge_tables` and the reclaim do, works
  today.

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
