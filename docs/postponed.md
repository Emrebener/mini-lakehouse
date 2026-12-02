# Postponed work

Things deliberately left out of the first version, kept here for future consideration. Each entry
says why it waits and what is already known. Nothing here is committed to, and the order is not a
priority order except for the first entry.

Facts marked "run" were tested in the throwaway spike on 2026-11-30. Facts marked "read" come
from documentation and were not tested.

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

## Snapshot expiry and orphan-file cleanup

Removing old table versions and the files only they point to.

- **Why it waits:** no tool in this stack frees the space.
- **Known (run):** PyIceberg 0.12.0 expired snapshots through Lakekeeper (5 down to 1) and the
  table stayed readable, but the files stayed in the store: 9 files and 516 MB were still there
  20 minutes later, of which the table referenced 1 file and 126 MB.
- **Known (read):** DuckDB 2.0.1 has no expiry function. Lakekeeper's snapshot expiry and
  orphan-file removal are part of its paid edition.
- **Known (run):** a table's vended credentials can list and read the table's own folder, so a
  custom cleanup is possible.
- **Consequence until then:** storage only grows. Compaction leaves the files it replaces behind.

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

- **Why it waits:** it is only worth building if NOAA's checksums are stable for unchanged data.
- **Known (run):** NOAA rewrote 14,282 of its 14,292 yearly Parquet files on 2026-11-30, including
  the year 1950, so timestamps say nothing. The ETags are plain MD5 values.
- **Next step:** compare a later listing with the one saved on 2026-11-30 at
  `spike/data/source_listing_2026-11-30.tsv` (outside version control).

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

## Smaller items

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
- **Compacting a lone data file with delete files.** DuckDB 2.0.1's `iceberg_rewrite_data_files`
  picks files by size only, so a partition with one data file keeps its delete files. Reads stay
  correct (merge-on-read applies them); `needs_compaction` does not count them, so the weekly
  job does not run for nothing. Run on 2026-12-02 in a throwaway warehouse; the extension's
  source gained `delete_file_threshold` and `delete_ratio_threshold` on 2026-11-26, after the
  build that DuckDB 2.0.1 installs (2026-11-18), which rejects both. This does not cover files
  written before a table was partitioned (a dbt first build): the rewrite groups all of those
  together and would pick them by size only, so `make compact` rewrites such a table once, every
  file, into its current partition spec.
