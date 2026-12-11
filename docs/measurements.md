# Measurements

Numbers from real runs against NOAA's public bucket, taken on 2026-12-02 between 04:56 and
07:08 UTC, and from checks made on the stack until 07:49 UTC (the section "Checks made while
writing the docs"; its test-suite counts were taken again on 2026-12-03). Every number below
comes from a command that was run; anything not measured says so.
The Spark numbers were taken on 2026-12-06 and have a section of their own:
[Spark: maintenance, the climate job, and both engines](#spark-maintenance-the-climate-job-and-both-engines-2026-12-06).
NOAA republishes its yearly files daily, at about 09:00 to 10:00 UTC on the days seen before;
every run here finished before 09:00. On 2026-12-02 it had not republished by 11:30 UTC (see
[A real increment](#a-real-increment-not-measured-on-2026-12-02)).

## The machine and the settings

- **Host:** AMD Ryzen 7 6800H (8 cores, 16 threads), 14.9 GiB RAM, 23 GiB swap, NVMe SSD,
  Arch Linux (kernel 7.2.14), Docker 29.9.3 with Compose 5.7.0.
- **Not a quiet machine:** a desktop session with a game, a browser and about 30 other containers
  was running. At the start 2.6 GiB was available and 8.9 GiB of swap was in use. Timings
  depend on that and on the network to NOAA's bucket (in us-east-1).
- **Versions:** DuckDB 2.0.1 (Python and dbt), dbt-oss 2.0.11, Dagster 1.13.31, Lakekeeper
  0.15.1, SeaweedFS 4.36, Postgres 17.
- **Settings:** the defaults, `LAKEHOUSE_MEMORY_LIMIT=3GB` and `LAKEHOUSE_THREADS=4`, in Python
  and in dbt. Before these runs the thread default was 6 and dbt ignored the setting; the dbt
  build then ran out of memory (see [Memory](#memory)).
- **How memory was sampled:** every 10 to 13 seconds: `MemAvailable` and swap from
  `/proc/meminfo`, SeaweedFS's container memory from `docker stats --no-stream`, the resident
  size of the pipeline's processes from `ps`, and DuckDB's spill folder with `du`. Peaks between
  samples are missed. `/usr/bin/time -v` gives each command's wall time and its largest process.
- **How size was measured:** `iceberg_files()` for the files each table references, SeaweedFS's
  filer (`fs.du` in `weed shell`) for everything in a table's folder, including metadata, and
  `du -sb /data` in the SeaweedFS container for the volume.

## Default years (2024 to 2026): `make load`

Success criterion 2. Run on an empty warehouse at the defaults, 05:12:09 to 05:15:25.

| Step | Time | Result |
|---|---|---|
| `raw/ghcn_daily`, 2024 to 2026 (one run) | 1 min 19 s run, 1 min 15 s step | 2024 in 28 s, 2025 in 26 s, 2026 in 21 s |
| The four reference tables (one run, in parallel) | 9 s run | countries 1.7 s, states 2.8 s, stations 5.2 s, elements 5.7 s |
| `dbt build` (one run) | 1 min 31 s run, 1 min 27 s build | 32 of 32 nodes passed |
| **`make load`, total** | **3 min 16 s** | exit 0 |

- The dbt models that took longest: `fct_daily_weather` 41.8 s, `fct_station_month` 26.0 s,
  `stg_ghcn__observations` 17.8 s. The other four took under a second each.
- **Checks:** all 35 passed: two per RAW asset (10) and the 25 dbt tests.
- **What was read from NOAA** (from the run metadata):

  | Year | Files | Bytes | Rows |
  |---|---|---|---|
  | 2024 | 137 | 120,847,152 | 38,455,780 |
  | 2025 | 127 | 117,198,901 | 36,355,784 |
  | 2026 (to the day of the run) | 112 | 93,195,068 | 29,397,028 |
  | Total | 376 | 331,241,121 | 104,208,592 |

  The reference files: stations 11,441,526 bytes (133,041 stations), countries 3,659 bytes (219),
  states 1,086 bytes (74). The element list is the committed CSV (395 bytes, 10 elements).

### The first attempt failed

The first `make load` (04:56:59, with `LAKEHOUSE_MEMORY_LIMIT=2GB` and `LAKEHOUSE_THREADS=4`
because only 2.6 GiB was free) loaded RAW in 1 min 49 s, then the dbt build failed after
1 min 35 s: the `unique` test on `fct_daily_weather.daily_weather_id` ran out of memory, and
`fct_station_month` and its three tests were skipped (32 nodes: 27 succeeded, 1 error, 4
skipped). The 21 other tests that ran passed, among them every `is_between` test and the
`relationships` test on `fct_daily_weather`. See [Memory](#memory) for the cause and the fix. Its
tables were dropped before the run above (their files stay in the store: dropping a table does
not remove them here).

## A second run with nothing changed: `make load` again

Success criterion 3. Run right after, 05:16:31 to 05:20:08.

| Step | Time | Written |
|---|---|---|
| `raw/ghcn_daily`, 2024 to 2026 | 2 min 32 s run, 2 min 28 s step: 2024 in 66 s, 2025 in 40 s, 2026 in 43 s | nothing |
| The four reference tables | 10 s run | nothing |
| `dbt build` | 35 s run, 30.8 s build (`fct_station_month` 18.1 s, `fct_daily_weather` 10.7 s) | nothing |
| **`make load`, total** | **3 min 37 s** | **no new snapshot in any of the 12 tables** |

- The run metadata for every year and every reference table reads `inserted 0, updated 0,
  deleted 0, snapshot_id None`. Each source had the same file count and total size as in the
  first run, and the sync found no row that differed, so NOAA had not changed the data in
  between.
- The snapshot count of every table, RAW, STAGING and MARTS, was the same before and after
  (`iceberg_snapshots`): `raw.ghcn_daily` 3, every other table 1.
- An unchanged year costs more than a new one: comparing a year with the table reads the source
  several times and joins it with the year's 30 to 38 million rows.

## One real day of changes: 2025, as republished on 2026-12-01

NOAA rewrites every yearly file every day, so the files do not say what changed. To see what one
day changes in a past year, NOAA's 2025 files as of 2026-12-02 07:07 UTC were compared with the
copy of 2025 that the spike made on 2026-11-30 at 16:50 UTC (`spike/data/ghcn_2025.parquet`,
written after that day's republish; outside version control, and deleted with the spike on
2026-12-03). The comparison used the sync's own
code, `validate_source` and `compute_changes` from `changes.py`, in a local DuckDB file with a 2GB
limit and 4 threads. The lakehouse was not involved. It took 37.5 s in all: 10.7 s to copy NOAA's
127 files (117,198,901 bytes) and 18.7 s for the change set. Largest process 2.25 GiB.

Of 36,355,786 rows, three differed:

| Station | Day | Element | 2026-11-30 | 2026-12-02 |
|---|---|---|---|---|
| USR0000ABNT | 2025-12-19 | TMAX | -217 (-21.7 °C), no quality flag | -217, quality flag `S` ("failed spatial consistency check" in NOAA's readme) |
| USW00023271 | 2025-06-01 | PRCP | 0 | gone |
| USW00023271 | 2025-06-01 | SNOW | 0 | gone |

So the sync's change set is 0 inserted, 1 updated and 2 deleted, and the year's live rows go from
36,355,786 to 36,355,784, the count the default load found. The two withdrawn rows were the
station's only observations in June 2025.

The main warehouse was loaded on 2026-12-02 from the files as they are now, so it holds the
"after" state; this change was never applied to it as an increment. Its rows for the two
station-days, read with plain queries, next to the "before" values computed from the copy with
the marts' own formulas:

| | Before (from the copy) | After (in the main warehouse) |
|---|---|---|
| `fct_daily_weather` USR0000ABNT, 2025-12-19 | `tmax_c` -21.7, `tmin_c` -26.1 | `tmax_c` NULL, `tmin_c` -26.1 |
| `fct_daily_weather` USW00023271, 2025-06-01 | `prcp_mm` 0.0, `snow_mm` 0 | no row |
| `fct_station_month` USR0000ABNT, 2025-12 | `avg_tmax_c` -7.483 (rounded), `days_with_tmax` 29 | `avg_tmax_c` -6.975, `days_with_tmax` 28 |
| `fct_station_month` USW00023271, 2025-06 | `total_prcp_mm` 0.0, `days_with_prcp` 1, `days_with_snow` 1 | no row |

`stg_ghcn__observations` holds the TMAX row with `quality_flag` `S` and `passed_quality_check`
false.

## The tables after the default load

| Table | Rows | Snapshots | Data files | Data bytes (`iceberg_files`) | Folder bytes (filer) |
|---|---|---|---|---|---|
| raw.ghcn_daily | 104,208,592 | 3 | 3 | 346.5 MB | 346,497,413 |
| raw.ghcn_stations | 133,041 | 1 | 1 | 3.6 MB | 3,639,086 |
| raw.ghcn_countries | 219 | 1 | 1 | under 0.1 MB | 10,295 |
| raw.ghcn_states | 74 | 1 | 1 | under 0.1 MB | 8,119 |
| raw.ghcn_elements | 10 | 1 | 1 | under 0.1 MB | 7,927 |
| staging.stg_ghcn__observations | 104,208,592 | 1 | 1 | 347.9 MB | 347,934,829 |
| staging.stg_ghcn__stations | 133,041 | 1 | 1 | 3.6 MB | 3,648,435 |
| staging.stg_ghcn__elements | 10 | 1 | 1 | under 0.1 MB | 7,255 |
| marts.fct_daily_weather | 34,766,636 | 1 | 1 | 491.6 MB | 491,647,157 |
| marts.fct_station_month | 1,342,863 | 1 | 1 | 26.3 MB | 26,262,531 |
| marts.dim_station | 133,041 | 1 | 1 | 3.6 MB | 3,648,448 |
| marts.dim_element | 10 | 1 | 1 | under 0.1 MB | 7,263 |

- No table had a delete file. Every row was live.
- **By layer (folder bytes):** RAW 350,162,840 (350 MB), STAGING 351,590,519 (352 MB), MARTS
  521,565,399 (522 MB), total 1,223,318,758 (1.22 GB). `raw.ghcn_daily` holds 1.05 times the
  bytes read from NOAA.
- **The volume** grew by 1,223,716,446 bytes, from 1,219,951,270 to 2,443,667,716 (`du -sb
  /data`). Before the load the bucket held 33,658,876 bytes that integration tests left behind
  and 1,165,213,657 bytes from the dropped first attempt (filer `fs.du`).
- `fct_daily_weather` and `stg_ghcn__observations` are one Parquet file each: dbt's first build
  writes a table in one statement. That file is unpartitioned, in partition spec 0: the
  post-hook partitions the table by year only after the first build, which makes spec 1 the
  default. `fct_daily_weather`'s file has 26 row groups of about 1.33 million rows. (The first
  `make compact` after the fix below rewrote both tables into spec 1.)

### Compared with the spike (design spec, section 6.8)

The spike measured 2025 alone from a local copy, with 6 threads; these runs read NOAA's bucket
over the network with 4 threads, and the machine was busier.

| 2025 | Spike | Here |
|---|---|---|
| Load into an empty table | `MERGE`: 55 s, 119 MB; plain `INSERT`: 6 s, 128 MB in 12 files | the sync's insert path, with validation: 26 s, one file of 122,301,871 bytes |
| Sync of the unchanged year | 48 s (`MERGE`), nothing written | 40 s, nothing written |

The dbt build is not comparable: the spike built one 36M-row staging table, two marts and two
tests in 4 to 5 s; here 7 models and 25 tests over 104M rows took 1 min 27 s on the first build
and 30.8 s with nothing to do.

## Memory

### The default years

| | First load (`make load`) | Second load, nothing changed |
|---|---|---|
| SeaweedFS, highest sample | 1,949 MiB | 1,721 MiB |
| The RAW step's process, highest sample | 1,673 MiB | 3,151 MiB, with up to 3.1 GB spilled to `.tmp/` |
| The dbt process, highest sample | 3,087 MiB | 3,025 MiB |
| Largest process (`time -v`) | 3.20 GiB | 3.20 GiB |
| Host memory available, lowest sample | 1,031 MiB | 843 MiB |
| Swap in use, highest sample | 12,745 MiB (10,335 at the start) | 13,405 MiB |

SeaweedFS used up to 2.0 GiB (2.004 GiB in the first attempt), more than the 0.5 to 1.2 GiB seen
in the spike, and kept 1.5 to 1.7 GiB after the loads finished.

### Why the dbt build ran out of memory, and the fix

The `unique` test on `fct_daily_weather` groups 34.8 million distinct 22-character keys. Most of
that state can spill to disk, but each thread also holds memory that cannot: scanning just the
`daily_weather_id` column with 6 threads took 925 MiB of DuckDB's non-spillable allocations
(`duckdb_memory()`, tag `ALLOCATOR`), while scanning `station_id` from a whole RAW year took
30 MiB. The keys are unique, so Parquet stores them without a dictionary, up to 35 MB per row
group.

DuckDB in dbt did not get `LAKEHOUSE_THREADS` and took one thread per core, 16 here. The test,
run inside the first `make load` and then alone with `python -m mini_lakehouse.dbt_runtime test
--select unique_fct_daily_weather_daily_weather_id` on the loaded tables:

| Memory limit | DuckDB threads | Result |
|---|---|---|
| 2GB | 16 (DuckDB's default in dbt) | out of memory in 3 of 3 runs (one in `make load`) |
| 3GB | 16 (DuckDB's default in dbt) | out of memory in 1 of 1 run |
| 2GB | 4 | out of memory in 1 of 1 run |
| 3GB | 6 | out of memory in 3 of 4 runs |
| 3GB | 4 | passed in 4 of 4 runs, 7.1 to 9.8 s each, largest process 2.84 GiB |

So dbt now runs DuckDB with `LAKEHOUSE_THREADS` (`profiles.yml`, `dbt_env`), and the default is
4 in Python and in dbt: at the default 3GB limit, 6 threads ran out of memory in 3 of 4 runs and
4 threads passed in 4 of 4. A test pins that dbt's DuckDB reports the configured threads and
memory limit.

## Test bounds against real data

No test failed on real data once the build had the memory it needs, so no bound and no test was
changed. The values the default years produced, against the bounds in `_marts.yml` and
`_staging.yml`:

| Column | Lowest | Highest | Bound |
|---|---|---|---|
| fct_daily_weather.tmax_c | -78.0 | 53.9 | -90 to 60 |
| fct_daily_weather.tmin_c | -85.4 | 43.0 | -90 to 60 |
| fct_daily_weather.prcp_mm | 0.0 | 852.0 | 0 to 2000 |
| fct_daily_weather.snow_mm | 0 | 1,250 | 0 to 20000 |
| fct_daily_weather.snwd_mm | 0 | 9,960 | 0 to 20000 |
| stg_ghcn__stations.latitude | -90.0 | 83.65 | -90 to 90 |
| stg_ghcn__stations.longitude | -179.9947 | 179.7414 | -180 to 180 |

- `climate_network` holds only HCN (1,218 stations), CRN (234) and nothing (131,589).
- Every station in `raw.ghcn_daily` for 2024 to 2026 is in NOAA's stations file, so both
  `relationships` tests pass without exceptions.
- 117,395 observations in STAGING failed NOAA's quality check and are left out of the marts.

## Full history in RAW

Success criterion 8. RAW only: no dbt model was built on it.

### NOAA has no files for 1751 to 1762

Listing the bucket (`read_blob('s3://noaa-ghcn-pds/parquet/by_year/*/*/*.parquet')`) on
2026-12-02 found files for 265 years: 1750, and 1763 to 2026. In all, 14,177 files and
9,459,945,082 bytes (the design spec counted 14,292 files and 9.6 GB on 2026-11-30).

`make backfill YEARS=1750...2023` therefore loaded 1750 (344,589 rows) and stopped at 1751 with
`SourceError: year 1751: no source files`, without a retry: 23 s, exit code 2. That is the sync's
rule: only the current year may have no files yet. One range cannot load the full history.

### The command: `make backfill-all`

`make backfill-all` lists the years the source publishes, splits them into runs of consecutive
years, and launches `raw/ghcn_daily` over each run as `make backfill` does, stopping at the first
that fails. `ARGS=--dry-run` prints the plan only. Against NOAA on 2026-12-02:

```
$ make backfill-all ARGS=--dry-run
s3://noaa-ghcn-pds: 265 years with files, in 2 ranges: 1750...1750, 1763...2026
```

The listing took 3.4 s (the whole command) and 15 HTTP requests, all of them list requests on
the bucket (`duckdb_logs_parsed('HTTP')`): 14,177 keys at 1,000 per page. No file is read.

The full history below was loaded before this command existed, by launching the same two ranges
by hand, so its time is the sum of those two runs. The command itself ran for real only on test
data (an integration test with a gap in the years); it was not run again over NOAA's history.

### Key and scope rules

Every one of the 265 years passed the sync's validation: no duplicate key, no null key, no row
outside its year. No year had to be skipped for these rules. Both RAW checks (live rows equal
source rows, no duplicate live key) passed for every year.

### The load

Into a second warehouse, `lakehouse_full` (see [What stays loaded](#what-stays-loaded)). It was
created through Lakekeeper's management API with the integration tests' own helper,
`create_warehouse("lakehouse_full")` in `tests/integration/conftest.py`: the same request body
as `scripts/lakekeeper_setup.sh`, with the key prefix `lakehouse_full`.

The two ranges were launched by hand, not with `make backfill`: the Makefile sets
`DAGSTER_HOME` to `.dagster_home`, so the main Dagster instance would have recorded the full
history's year partitions as materialized although the main warehouse does not hold them. The
commands were the `make backfill` recipe with another warehouse and another Dagster instance,
each run under `/usr/bin/time -v`:

```
LAKEHOUSE_WAREHOUSE=lakehouse_full DAGSTER_HOME=$PWD/.tmp/dagster_home_full \
  uv run dg launch --assets raw/ghcn_daily --partition-range "1750...1750"    # 11.4 s
LAKEHOUSE_WAREHOUSE=lakehouse_full DAGSTER_HOME=$PWD/.tmp/dagster_home_full \
  uv run dg launch --assets raw/ghcn_daily --partition-range "1763...2026"    # 48 min 7 s
```

`.tmp/dagster_home_full` held a copy of `.dagster_home/dagster.yaml`. The second command ran from
05:24:03 to 06:12:11 UTC; the step took 47 min 46 s. `make backfill-all` launches the same two
ranges. At the time it took the warehouse from `LAKEHOUSE_WAREHOUSE` and always used the main
Dagster instance; since the final review, `make warehouse NAME=lakehouse_full` and
`make backfill-all WAREHOUSE=lakehouse_full` do what was done here by hand (the instance is
`.dagster_homes/lakehouse_full`), and the command refuses the main warehouse without
`ARGS=--into-main`. Not run again over NOAA's history.

| | |
|---|---|
| Rows | 3,260,473,317, all live |
| Years (partitions) | 265, one data file and one snapshot each |
| Data files (`iceberg_files`) | 10,000,938,503 bytes |
| The warehouse's folder (filer) | 10,005,962,245 bytes |
| Volume growth (`du -sb /data`) | 10,013,492,462 bytes |
| Read from NOAA | 14,177 files, 9,459,945,082 bytes (RAW holds 1.06 times that) |
| Largest year | 2010, 41,563,515 rows |

| Years | Rows | Data bytes | Sync time per year: average, longest |
|---|---|---|---|
| 1750 to 1899 | 41,815,378 | 89,521,855 | 1.4 s, 5 s (1763 to 1899) |
| 1900 to 1949 | 565,836,389 | 1,569,204,941 | 9.5 s, 21 s |
| 1950 to 1999 | 1,638,827,014 | 5,030,566,020 | 27.5 s, 39 s |
| 2000 to 2023 | 909,785,944 | 2,964,309,337 | 30.8 s, 37 s |
| 2024 to 2026 | 104,208,592 | 347,336,350 | 26.0 s, 32 s |

The time per year is the gap between consecutive "year N" log lines. From 1900 on, the sync
loaded 1.2 to 1.3 million rows per second.

**Memory and disk during the load:** SeaweedFS's highest sample was 2,385 MiB, at the end of the
load. Right after it, with the counting queries above, SeaweedFS held 3.3 GiB, and 1.9 GiB a few
minutes later. The pipeline's largest process reached 3.10 GiB (`time -v`; highest sample 2,989
MiB), and DuckDB spilled nothing worth counting (`.tmp/` never held more than 4 MB, logs
included). The host's available memory fell to 709 MiB at the lowest sample, and swap in use rose
to 14,399 MiB. Free disk space fell by 10.2 GB, from 102,939,308,032 to 92,694,044,672 bytes.

**Not measured:** whether a run longer than an hour fails when the one-hour storage credentials
expire. This one took 48 minutes.

## What stays loaded

The full history stays in the second warehouse, `lakehouse_full`. The main warehouse,
`lakehouse`, holds 2024 to 2026, the years that STAGING and MARTS are built and tested on. Why:

- The dbt models read all of RAW. With 3.26 billion rows in the main RAW, the next `make load` or
  daily refresh would merge 31 times the default rows into STAGING and the marts, and merging is
  the slow path. The design promises the models for 2024 onward only, and building them over the
  full history is on the postponed list.
- On this machine the default build already needs about 3 GiB for DuckDB next to 2 GiB for
  SeaweedFS, with about 1 GiB left (measured). The test that set the memory floor, `unique` on
  `fct_daily_weather`, groups every row's key, so its need should grow with the rows. That is
  reasoning, not a measurement: no build ran over more than the default years.
- No dbt build ran over the full RAW, so its limit is not measured.

`lakehouse_full` has its own folder in the bucket (`lakehouse_full/`), 10.0 GB.

Two stray loads went into the main warehouse on the way: 1750 from the `make backfill` above, and
1763 to 1793 from a backfill stopped once the full history was to go to its own warehouse.
Their 384,687 rows were removed with one `DELETE` under the writer lock. They are still readable
in the table's older snapshots, and the `DELETE` left 32 delete files (1,600,359 bytes).

## Compaction: `make compact`

The main warehouse's `raw.ghcn_daily` held 32 delete files, all from the hand-run `DELETE`, each
in a partition with a single data file.

### The first run did nothing and said otherwise

Run on the main warehouse at 06:13:20, in 0.6 s, the first version printed:

```
lake.raw.ghcn_daily: data files 35 -> 35, delete files removed 32, 0 bytes rewritten
lake.staging.stg_ghcn__observations: no compaction needed
lake.marts.fct_daily_weather: no compaction needed
lake.marts.fct_station_month: no compaction needed
```

`raw.ghcn_daily` kept the same 36 snapshots, 35 data files and 32 delete files. "delete files
removed 32" was the number before the rewrite, and the table still crossed the threshold, so the
weekly job would have repeated that run every week. (Before an earlier fix in this round, the
command had failed outright with a `BinderException` on `fct_station_month`: `iceberg_files` has
no `partition` column for a table without partitions.)

### Why a lone data file keeps its delete files

DuckDB 2.0.1's `iceberg_rewrite_data_files` chooses data files by size only. A file below 75% of
the 512 MiB target, or above 180% of it, is a candidate, and a partition is rewritten when it
holds at least `min_input_files` candidates or one oversized file (the extension's
`rewrite_data_files_planner.cpp` at the installed build). Delete files play no part in the
choice, and the installed build rejects `delete_file_threshold` and `delete_ratio_threshold`
("Invalid named parameter"). The extension's source gained them on 2026-11-26; the installed
build is from 2026-11-18.

In a throwaway warehouse with four year partitions (one file with some rows deleted, one file
without deletes, one file with every row deleted, two small files):

| Options | Result |
|---|---|
| `min_input_files => 2`, the call `make compact` makes | no single-file partition rewritten (tried on single-file partitions only) |
| `min_input_files => 1`, `min_file_size_bytes => 0` (with or without a wide `max_file_size_bytes`) | nothing rewritten, not even the files with deletes |
| `min_input_files => 1`, default minimum size | every partition rewritten, the one without deletes too |
| `min_input_files => 1`, `max_files_to_rewrite => 1` | the first partition only, whether or not it has deletes |

No combination rewrites only the files that have deletes.

### The second version

- The check counts only delete files a rewrite can reach: those in a partition that the rewrite
  will choose, by the same size band, which `make compact` now passes to the rewrite. Reads still
  apply the others (merge-on-read).
- The report gives the delete files before and after the rewrite, both counted from
  `iceberg_files`.
- Run twice on the main warehouse after the change, each time in under 0.5 s:

  ```
  lake.raw.ghcn_daily: no compaction needed
  lake.staging.stg_ghcn__observations: no compaction needed
  lake.marts.fct_daily_weather: no compaction needed
  lake.marts.fct_station_month: no compaction needed
  ```

  The snapshot counts stayed 36, 1, 1 and 1. `raw.ghcn_daily` has 32 delete files and none a
  rewrite can reach. This version missed one case, described next.
- A sync that changes rows writes the new versions as a new data file in the same partition, so
  a partition with deletes from the sync should hold two or more candidates and stay reachable.
  That follows from merge-on-read and the size band (a year's file is about 120 MB, under the
  384 MiB bound), not from a run on real data.
- On `lakehouse_full`, the check finds nothing to do: 265 data files, one per partition, and no
  delete files.

### Files from before a table was partitioned

`stg_ghcn__observations` and `fct_daily_weather` each held one data file in partition spec 0,
unpartitioned, written by dbt's first build, while their default spec is 1 (by year). The rewrite
puts the files of every older spec into one group and picks them by size only. Staging's file
(347,927,320 bytes) would be the group's one candidate, and a group needs two. The fact's file
(491,639,730 bytes) lies inside the band. So every later merge or tombstone delete against those
files would add a delete file no compaction reaches, while the check said "no compaction needed".
A review found this from the catalog and the planner's source. It had not happened yet: both
tables had no delete files.

Now a table with data files outside its default spec needs compaction, and `make compact`
rewrites that table once, every file, into the default spec (`rewrite_all => true,
output_spec_id => <the default spec id>`). After that, merge deletes land in year partitions next
to the new data files, where the normal rule reaches them.

Run once on the main warehouse at 06:48:26, in 56.75 s:

```
lake.raw.ghcn_daily: no compaction needed
lake.staging.stg_ghcn__observations: data files 1 -> 3, delete files 0 -> 0, 347927320 bytes rewritten, every file into the default partition spec
lake.marts.fct_daily_weather: data files 1 -> 3, delete files 0 -> 0, 491639730 bytes rewritten, every file into the default partition spec
lake.marts.fct_station_month: no compaction needed
```

| Table | Before: data files (spec), bytes; delete files; snapshots | After |
|---|---|---|
| raw.ghcn_daily | 35 (spec 0, the default), 347,430,299; 32; 36 | unchanged |
| staging.stg_ghcn__observations | 1 (spec 0), 347,927,320; 0; 1 | 3 (spec 1, one per year), 353,534,107; 0; 2 |
| marts.fct_daily_weather | 1 (spec 0), 491,639,730; 0; 1 | 3 (spec 1, one per year), 493,448,433; 0; 2 |
| marts.fct_station_month | 1 (spec 0, the default), 26,255,705; 0; 1 | unchanged |

- The rows did not change: the row count and the sum of a hash of every whole row were the same
  before and after (104,208,592 and 34,766,636 rows).
- The largest process reached 2.65 GiB (`time -v`); SeaweedFS's highest sample was 2.25 GiB.
- The volume grew by 847,142,452 bytes, from 12,481,659,304 to 13,328,801,756: the replaced
  files stay in the store.
- A second `make compact` reported "no compaction needed" for all four tables (0.69 s). A
  `dbt build` afterwards passed 32 of 32 nodes and wrote no snapshot.

### What a round costs, and the thresholds after the final review

Reasoning from the file sizes, not a run. On 2026-12-02 after the rewrite above, the data files of
the two years the daily refresh changes were, from `iceberg_files`:

| Table | 2025 | 2026 | Both |
|---|---|---|---|
| raw.ghcn_daily | 122,301,871 | 98,273,348 | 220,575,219 |
| staging.stg_ghcn__observations | 125,145,022 | 99,104,330 | 224,249,352 |
| marts.fct_daily_weather | 173,768,754 | 141,758,698 | 315,527,452 |
| marts.fct_station_month (unpartitioned, whole table) | | | 26,255,705 |
| Total | | | 786,607,728 |

DuckDB 2.0.1's rewrite has no partition filter (its parameters are `table_name`,
`target_file_size_bytes`, `min_file_size_bytes`, `max_file_size_bytes`, `min_input_files`,
`max_files_to_rewrite`, `rewrite_all` and `output_spec_id`, from `duckdb_functions()`), so a
round rewrites every partition that holds two files under 384 MiB: after a few days of changes,
both years. The first rule (more than 5 reachable delete files, or 20 mergeable small files, in a
table) would have been crossed within a week, so the weekly job would copy those 786,607,728
bytes every week, about 41 GB a year that nothing in the stack could free at the time. (Spark's
snapshot expiry came later:
[Maintenance on a practice warehouse](#maintenance-on-a-practice-warehouse).)

The rule now judges each partition: its position-delete rows (`content` 1, `record_count`) at
least 10% of its data rows, at least 100 delete files, or more than 100 small files to merge.
In a throwaway table, each `DELETE` wrote one position-delete file per data file it removed rows
from (`test_maintenance.py::two_year_table`). A day of changes therefore adds one small data file
and one or more delete files to each partition it changes; at the measured day's 3 changed rows of
36,355,786, the deleted share stays far below 10%. Expected, not measured: a round for the three
large tables after about 100 days of daily changes.

## Checks made while writing the docs

Run on 2026-12-02 between 06:59 and 07:49 UTC (the test suites again on 2026-12-03), on the
same machine, mostly in throwaway warehouses (`test_<8 hex>`, created with `create_warehouse` from
`tests/integration/conftest.py` and deleted afterwards). None of them wrote to the main warehouse.

### Vended credentials

- **Lifetime:** the session token a table load returns is a JWT whose `exp` minus `iat` is
  3,600 s (only these claims were decoded; the token was never printed). `tokenDuration` is `1h`
  in `compose.yaml`.
- **Reuse:** two separate `uv run python` processes, a few seconds apart at 07:16 UTC, loaded
  `raw.ghcn_states` and `raw.ghcn_countries` from the main warehouse (read only). Both got the
  tokens issued at 06:49:46 UTC (the same `jti`), with 33.7 minutes left.

### Snapshot expiry

A table `lake.p.t` with five snapshots: two inserts, an `UPDATE`, a `DELETE` (three data files and
two delete files), then `iceberg_rewrite_data_files(..., rewrite_all => true)` (one data file).
Files in the store were listed from SeaweedFS's filer (`weed shell`, `fs.tree` and `fs.du`), not
from the catalog. Two runs.

| Call | Result | Snapshots | Parquet files in the table's folder |
|---|---|---|---|
| `iceberg_expire_snapshots('lake.p.t', retain_last => 1)` | `(0, 5)` | 5 | 6 |
| `... older_than => TIMESTAMP '2026-12-02 07:01:56', retain_last => 1` (UTC now) | `(4, 1)` | 1 | 6, the same files, also 60 s and 5 min later |

- After the second call, `AT (VERSION => <oldest>)` failed with "Could not find snapshot with id
  2432774225123492103"; the current rows were unchanged.
- The folder's metadata files went from 22 to 23, and its size from 84,860 to 85,673 bytes. The
  extension's expiry only commits a `remove-snapshots` update to the catalog and writes no file
  (`expire_snapshots_operator.cpp` at the installed build, `f979b5b28a`), so the new file is the
  metadata file that Lakekeeper wrote for the commit.
- Why the first call removed nothing: without `older_than`, the cutoff is now minus the table
  property `history.expire.max-snapshot-age-ms`, 5 days by default (`expire_snapshots_planner.cpp`).

### `dbt build --full-refresh`, on the test fixture

`uv run python -m mini_lakehouse.dbt_runtime build --full-refresh`, the command `make
full-refresh` runs, in a throwaway warehouse loaded with the integration tests' fixture: 32 of 32
nodes passed in 1.4 s. dbt's log (`dbt_project/logs/dbt.log`) shows, for `fct_daily_weather`: an
insert into `fct_daily_weather__dbt_tmp`, a rename of the live table to
`fct_daily_weather__dbt_backup`, a rename of the new table into place, the partitioning post-hook,
and `drop table if exists ..._dbt_backup`. Afterwards the table had one snapshot (`append`), and
its one data file was in partition spec 0. Not run on the default years.

### The test suites

`make test` and `make test-integration` on 2026-12-03 at 01:49 UTC, at commit 11c7cd3, against
the running services. The times are pytest's own:

- unit: 82 passed in 5.58 s;
- integration: 57 passed in 79.46 s.

The first count, on 2026-12-02 at 07:49 UTC, was 56 unit tests in 5.11 s and 51 integration tests
in 87.33 s; tests were added in the final review.

## Spark: maintenance, the climate job, and both engines (2026-12-06)

Taken on 2026-12-06 between 04:37 and 15:24 UTC, on the same machine as above (AMD Ryzen 7 6800H,
16 threads, 14.9 GiB RAM, 23 GiB swap, Docker 29.9.3 with Compose 5.7.0), at commit 88a6a86, with
Spark 4.1.4 and Iceberg 1.12.0 in the image `mini-lakehouse-spark`. The settings were the
defaults: a 3 GiB container limit, a 1 GiB heap and 2 cores for Spark
(`LAKEHOUSE_SPARK_MEMORY`, `LAKEHOUSE_SPARK_HEAP`, `LAKEHOUSE_SPARK_CORES`), and 3 GB and 4
threads for DuckDB.

- **Not a quiet machine.** At the start 4,332 MiB was available and 10,019 MiB of swap was in
  use.
- **Storage** was measured as before: `fs.du` of a folder in SeaweedFS's filer for the logical
  bytes, and `du -sb /data` in the SeaweedFS container for the disk bytes.
- **Memory** was sampled every 10 seconds: `MemAvailable` and swap from `/proc/meminfo`, and
  `docker stats --no-stream` for the SeaweedFS and Spark containers. The size of Spark's working
  files is the container's writable layer from `docker ps -s`, every 20 seconds. Peaks between
  samples are missed.
- Nothing here wrote to `lakehouse` or `lakehouse_full`. Afterwards `lakehouse_full` still held
  3,260,473,317 rows in 10,005,962,245 bytes, and `lakehouse` its 12 tables in 3,238,414,451
  bytes with the same snapshot counts.

### Maintenance on a practice warehouse

A warehouse `practice` (`make warehouse NAME=practice`), loaded with 2024 to 2026 from NOAA by the
three `dg launch` commands of `make load` with `LAKEHOUSE_WAREHOUSE=practice` and a Dagster
instance of its own, then compacted with `make compact ARGS=--all`.

| Step | Time | Logical bytes (`practice/`) | Disk bytes (`/data`) |
|---|---|---|---|
| Before | | 0 | 13,475,330,313 |
| Load: RAW, the reference tables, dbt | 1 min 46 s, 18 s, 2 min 5 s | 1,238,887,878 | 14,714,574,028 |
| `make compact ARGS=--all` | 1 min 11 s | 2,477,084,507 | 15,952,916,200 |
| The audit: `make maintain ARGS="--older-than <now> --keep 1"` | 42 s | 2,477,084,507 | 15,953,127,810 |
| The same with `--apply` | 65 s | 1,249,185,466 | 15,953,145,875 |
| The whole load again, nothing changed | 2 min 24 s (RAW), 36 s (dbt) | 1,249,185,466 | 15,953,185,748 |

- **The warehouse:** 104,868,718 rows in `raw.ghcn_daily`, 34,944,440 in `fct_daily_weather`,
  1,365,672 in `fct_station_month`.
- **The compaction** rewrote the four maintained tables whole: 349,946,636 bytes of
  `raw.ghcn_daily`, 351,831,488 of `stg_ghcn__observations`, 499,316,997 of `fct_daily_weather`
  and 26,773,692 of `fct_station_month`. The files it replaced stayed, referenced by the older
  snapshots.
- **This is the largest possible effect:** a cutoff of now and one snapshot kept. The applied run
  also passed the flag that allows orphans newer than 24 hours, through
  `maintain(..., allow_recent_orphans=True)`: the command line has no such flag.
- **The audit's prediction** was 6 files and 1,227,868,813 bytes: 3 files of `raw.ghcn_daily`
  (4 snapshots), and 1 file each of `stg_ghcn__observations`, `fct_daily_weather` and
  `fct_station_month` (2 snapshots each).
- **The applied run** reported exactly that as freed, took those four tables to 1 snapshot each,
  and found no orphan file. The folder shrank by 1,227,899,041 bytes; the 30,228 bytes beyond the
  prediction are manifests and manifest lists (reasoning: the audit predicts data and delete
  files only).
- **Afterwards** DuckDB read all 12 tables with the same row counts, and the whole load, run
  again, left the newest snapshot of every one of the 12 tables as it was.
- **Memory:** the Spark container's highest sample over both runs was 1.591 GiB. Over the whole
  practice run, the host's lowest available memory was 1,030 MiB (during the dbt build of the
  load) and SeaweedFS's highest sample 3.218 GiB.

### Disk space: the vacuum

The disk bytes did not move with the logical bytes. SeaweedFS keeps objects in volume files of at
most 1024 MB; a delete marks bytes in a volume as deleted, and the file shrinks only when the
volume is vacuumed (`volume.list` and `volume.vacuum` in `weed shell`).

| Moment | Volumes with garbage | Disk bytes (`/data`) |
|---|---|---|
| After the maintenance | 14: 646,428,445 of 1,080,329,120 bytes deleted (60%); 15: 611,179,941 of 1,074,635,848 (57%) | 15,953,187,311 |
| After the owner's vacuum of 14 and 15, 04:54 UTC | 14: 432,855,832 bytes; 15: 463,448,888 | 14,694,011,776 |
| After dropping `practice` with purge, 07:37 UTC | 15: 463,445,194 of 623,893,816 (74%); 16: 774,763,025 of 850,932,648 (91%) | 15,072,443,362 |
| After SeaweedFS vacuumed 15 and 16 by itself, 07:51 UTC | 15: 163,828,192 bytes; 16: 84,478,512 | 13,846,049,977 (read at 15:23 UTC) |

- **The owner's vacuum** freed 1,259,175,535 bytes on disk. The command needs the shell's lock:

  ```bash
  printf 'lock\nvolume.vacuum -collection lakehouse -volumeId 14,15\nunlock\n' | docker compose exec -T seaweedfs weed shell
  ```

  Without `lock` it answers `error: need to run "lock" first to continue` and does nothing.
- **Dropping `practice`:** `purge_tables` dropped the 12 tables through the catalog with purge in
  4 s and left no dead folder; the warehouse was then deleted. The folder went from 1,249,185,466
  bytes to 0.
- **SeaweedFS also vacuums by itself.** 14 minutes after the drop, its log shows "Vacuum task
  completed successfully" for volumes 16 and 15, with garbage ratios of 0.91 and 0.74. Nobody ran
  a command. Whether it would also have taken volumes 14 and 15 in the morning is not known: the
  owner's vacuum came 9 minutes after those deletes.
- The disk figures between 04:54 and 15:23 also include what the climate job wrote (below).

### The climate job over the full history

`make warehouse NAME=lakehouse_climate`, then `make climate`: it reads `raw.ghcn_daily` of
`lakehouse_full` and writes `climate.station_month` and `climate.station_normal` to
`lakehouse_climate`.

| | First run | Second run, nothing changed |
|---|---|---|
| From, to (UTC) | 04:49:42 to 06:10:01 | 06:11:11 to 07:34:18 |
| Time (`time -v`) | 1 h 20 min 18 s | 1 h 23 min 7 s |
| `station_month` | 39,185,918 rows inserted, table created | 0 inserted, 0 updated, 0 deleted: nothing written |
| `station_normal` | 978,101 rows inserted, table created | nothing written |
| Folder `lakehouse_climate/` | 377,913,526 bytes | 377,913,526 bytes |
| Spark container, highest sample | 2.036 GiB | 1.895 GiB |
| Spark's working files, highest sample | 57.9 GB | 56.6 GB |

- **Read:** 3,260,473,317 rows, the source table's `total-records`.
- **`station_month`:** 132,849 stations, months from 1750-02 to 2026-11, in 265 data files, one
  per year, 364,003,513 bytes; the smallest file is 3,310 bytes and the largest 4,401,115.
- **`station_normal`:** 7 data files, 13,850,428 bytes.
- **After the second run** each table still had one snapshot.
- **The working files** are Spark's shuffle and checkpoint data, in the container's writable
  layer on the host's disk. They are removed with the container. The host had 122 GB free before
  the first run.
- **Each run outlasted its credentials:** a vended token lives 3,600 s, and both runs took about
  80 minutes without a storage error. That Iceberg refreshes them was shown on its own in the
  spike (the Spark design spec, section 6.8); a token's lifetime is under
  [Vended credentials](#vended-credentials).
- **The host** during the first run: lowest available memory 1,704 MiB, highest swap in use
  12,997 MiB, SeaweedFS's highest sample 2.427 GiB.

### The same job in DuckDB

The same two tables as SQL in DuckDB 2.0.1 over `lakehouse_full` (read only), written to Parquet
files under `.tmp/`, with the defaults of 3 GB and 4 threads.
The two scripts are `scripts/measurements/duckdb_climate.py` (one statement) and
`scripts/measurements/duckdb_climate_by_year.py` (one statement per year).

| Attempt | Result |
|---|---|
| One statement for all years | Failed after 1 min 4 s: `Out of Memory Error: could not allocate block of size 256.0 KiB (2.7 GiB/2.7 GiB used)`. The largest process reached 3,157,876 kB, and DuckDB had spilled 12,777,453,456 bytes to `.tmp/`. |
| One statement, 2 threads | Not measured. It was stopped 2 seconds after its start, when the machine ran low on memory for another reason. |
| One statement per year (a month never crosses a year), then the normals | 5 min 20 s in all: 39,185,918 station-months in 318 s, the slowest year (2008) in 4.1 s, and 978,101 normals in 1 s. The largest process reached 3,250,760 kB. |

So on this machine, for this job, DuckDB year by year was about 15 times as fast as Spark with 2
cores and a 1 GiB heap (5 min 20 s against 1 h 20 min 18 s), and DuckDB in one statement did not
finish at all. Spark was not tried with other settings.

### Spark's tables against DuckDB's

The year-by-year Parquet files compared with the tables in `lakehouse_climate`, by a full join on
the key, in DuckDB (`scripts/measurements/compare_engines.py`).

- **`station_month`:** 39,185,918 station-months on both sides. Every count and total is equal,
  and `avg_tmax_c`, `avg_tmin_c` and `total_prcp_mm` are equal bit for bit in every row.
- **`station_normal`:** 978,101 rows on both sides, with the same keys and the same three year
  counts. The normals themselves are not bit-equal: 306,170 values of `normal_tmax_c`, 306,316
  of `normal_tmin_c` and 233,628 of `normal_prcp_mm` differ. The largest absolute difference is
  4.84e-10.
  - **Why:** the Spark job rounds each monthly value to 9 decimal places before it averages, so
    that the result does not depend on the order rows arrive in (`spark/jobs/weather.py`). DuckDB
    here took a plain average of doubles. For example Spark has -0.032258065 where DuckDB has
    -0.03225806451612903.
  - **Relative to the value,** 1,688 normals differ by more than 1e-9 (576 of `normal_tmax_c`,
    1,112 of `normal_tmin_c`, none of `normal_prcp_mm`): the ones close to 0. The largest
    relative difference is 1.12e-06.

### The cross-check against dbt on real data

`make climate-check`, from 15:20:26 to 15:22:57 UTC (2 min 31 s): the job's monthly half over
`lakehouse`'s own RAW (read only) into `climate_check.station_month` of `lakehouse_climate`,
compared with `lakehouse`'s `marts.fct_station_month`.

- **1,342,863 station-months compared, 0 differ.** The comparison takes counts and the snow total
  exactly and the three doubles within 1e-9 relative.
- The Spark container's highest sample was 1.661 GiB. The table it wrote has 3 data files,
  11,693,241 bytes. `lakehouse_climate/` then held 389,620,453 bytes.

### Dead folders in the bucket: two dry runs of the reclaim

Two read-only runs of the reclaim on 2026-12-06. Only the second run's time, 15:23 UTC, was
recorded. Neither changed anything: without `--apply` the reclaim only reads the catalog and the
filer.

- **`make reclaim`** (the warehouse `lakehouse`): 11 dead folders, 1,165,213,657 bytes. That is
  the size of the first, failed default load's dropped tables on 2026-12-02
  ([The tables after the default load](#the-tables-after-the-default-load)).
- **`make reclaim ARGS=--list-deleted`**: 120 folders of deleted warehouses, 98,125,044 bytes.

### The steps on `lakehouse` and the rest of the bucket (2026-12-06 to 2026-12-08)

Run on the owner's word, after the dry runs above. They changed `lakehouse` and the bucket for
good. `lakehouse_full` (10,005,962,245 bytes) and `lakehouse_climate` (389,620,453 bytes) stayed
as they were.

| Step | When (UTC) | Time | Folder `warehouse/` afterwards | Disk bytes (`/data`) |
|---|---|---|---|---|
| Before | 2026-12-06 16:40 | | 3,238,414,451 | 13,846,062,445 |
| A one-off expiry of two tables | 2026-12-06 18:25 | 51 s | 2,398,838,252 | 13,846,081,062 |
| The reclaim of `lakehouse`'s dead folders | 2026-12-06 18:26 | 1 min 38 s | 1,233,624,595 | 13,846,164,618 |
| The reclaim of the deleted warehouses' folders | 2026-12-06 18:28 to 2026-12-08 11:42, in two runs | see below | 1,233,624,595 | 12,098,206,627 |

- **The expiry:** `make maintain ARGS="--apply --keep 1 --older-than 2026-12-06T18:25:23Z --tables
  marts.fct_daily_weather,staging.stg_ghcn__observations"`, as run then; `--allow-main`, which
  this command now needs on `lakehouse`, came later. The audit two hours earlier, the same
  command without `--apply`, predicted 2 files and 839,567,050 bytes. The run freed exactly
  those: the first build's file of `fct_daily_weather` (491,639,730 bytes) and of
  `stg_ghcn__observations` (347,927,320 bytes). Both tables went from 2 snapshots to 1, and no
  orphan file was found. The folder shrank by 839,576,199 bytes; the 9,149 bytes beyond the
  prediction are manifests and manifest lists (reasoning, as for the practice warehouse).
- **Afterwards** DuckDB read all 12 tables: 104,208,592 rows in `raw.ghcn_daily`, which kept its
  36 snapshots, 34,766,636 in `fct_daily_weather` and 1,342,863 in `fct_station_month`. The other
  eleven tables have 1 snapshot each.
- **`make reclaim ARGS=--apply`** registered and dropped with purge the 11 dead folders of
  `lakehouse`: 1,165,213,657 bytes. A dry run afterwards listed none.
- **The deleted warehouses,** 120 folders (114 named `test_…`, 6 `probe_…`), 98,125,044 bytes:
  `python -m mini_lakehouse.reclaim --apply --deleted-warehouse <the 120 names>`.
  - **The first run** was stopped from outside while the machine was short of memory. Its end
    was not recorded; it was found stopped on 2026-12-07 at 04:12 UTC. By then 17 folders,
    14,239,531 bytes, were left, and one warehouse, `test_e134ceb1`, existed again with an empty
    `reclaim` namespace and 25 dead folders (298,107 bytes).
  - **That warehouse was finished by hand** on 2026-12-08: the empty namespace dropped,
    `reclaim(settings, apply=True)` on it (25 folders in 147 s), and the warehouse deleted.
  - **The second run,** 2026-12-08 from 10:04:08 to 11:42:30, took the remaining 17 warehouses,
    933 table folders, in 1 h 38 min 21 s: about 6 seconds per folder.
  - **Afterwards** `--list-deleted` listed nothing, the catalog held three warehouses
    (`lakehouse`, `lakehouse_full`, `lakehouse_climate`), and the bucket held 11,629,207,293
    bytes, which is exactly the sum of their three folders.
- **Disk space.** Nobody ran a vacuum. SeaweedFS's log shows its own vacuum of volumes 1 and 3 on
  2026-12-06 at 18:37, 9 minutes after the reclaim of `lakehouse`'s folders, and of volume 1 again
  on 2026-12-07 at 00:00, 02:16 and 02:50. The disk bytes were 12,101,285,493 on 2026-12-07 at
  04:12 and 12,098,206,627 at the end.

### The memory limit, lowered until the job is killed (2026-12-08)

Run on 2026-12-08 between 12:35 and 14:00 UTC, on the same machine, while writing
[EXERCISES.md](../EXERCISES.md) exercise 12. The row of the defaults is from an earlier rerun
for exercise 11, made the same way as the first round below, that ended at 12:12:05 UTC. The
job: the climate job from `lakehouse`'s RAW (only read) into a practice warehouse that already
held its two tables, so every run was a rerun that writes nothing, with 2 cores. Two rounds: the
first ran `make climate` with `LAKEHOUSE_CLIMATE_SOURCE=lakehouse`,
`LAKEHOUSE_CLIMATE_WAREHOUSE=practice` and the settings below, timed with `/usr/bin/time`; the
second called `climate(...)` from a Python session with
`dataclasses.replace(settings, ...)`, timed around the call. The Spark container's memory was
sampled with `docker stats --no-stream` in a loop with a 5-second pause, about every 7 seconds,
so a peak between samples is missed.

| `LAKEHOUSE_SPARK_MEMORY`, `LAKEHOUSE_SPARK_HEAP` | Result | Time | Highest sample |
|---|---|---|---|
| 3g, 1g (the defaults; first round only) | passed, nothing to write | 239.31 s | 1.713 GiB |
| 2g, 1g | passed, nothing to write, both times | 230.44 s; 226 s | 1.642 GiB; 1.573 GiB |
| 1g, 1g | killed, all three times | 19.50 s, 20.05 s; 19 s | 533.2 MiB, 565.3 MiB; 478.3 MiB |
| 1g, 512m | killed, both times | 252.41 s; 249 s | 1023 MiB; 1021 MiB |

- **The runner's error,** each time: `SparkJobFailed: climate.py was killed at the container's
  memory limit of 1g (exit 137). Raise LAKEHOUSE_SPARK_MEMORY, or lower LAKEHOUSE_SPARK_HEAP (now
  1g) or LAKEHOUSE_SPARK_CORES (now 2).`, with "(now 512m)" for the smaller heap. These were the
  project's first kills at the container's limit; before, only the unit test
  `test_exit_137_is_reported_as_the_memory_limit` covered the message.
- **The kernel's log** (`journalctl -k`) has one line per kill, five in all: "Memory cgroup out of
  memory: Killed process <pid> (java)", with an `anon-rss` of 1,004,532 to 1,007,152 kB, `UID:185`,
  and the container's cgroup, `docker-<container id>.scope`.
- **Docker's events:** `docker events --filter event=oom`, streaming during the second round's
  runs, printed one line per kill: `<time> container oom <container id> (..., name=mini-lakehouse-spark-run-<id>, ...)`.
  A query of a past window (`--since` and `--until`) found the first kill's event at first, and
  nothing minutes later.
- **What a kill left:** no Spark container (`docker ps -a`), and the practice warehouse's two
  tables with one snapshot each.
- **Where the 512m-heap runs died** is not known: the runner's error carries the job's last
  lines, and those were start-up lines. That the smaller heap only delayed the kill suggests that
  memory outside the heap grew past the limit (reasoning, not measured).
- Each result but the defaults' was seen two or three times, the defaults' once, on this machine
  only.

### The Spark image, the test suites and CI

- **The image:** the base image `apache/spark:4.1.4-scala2.13-java21-python3-ubuntu` is
  2,183,869,270 bytes and took 43 s to pull (2026-12-05). `mini-lakehouse-spark` is
  2,427,491,004 bytes. With the base image present, a build without cache took 14 s (the two
  jars 6.7 s, pytest 3.3 s).
- **The suites on this machine,** 2026-12-06, at commit 88a6a86, pytest's own times:
  - unit (`make test`): 156 passed in 5.60 s;
  - in the image (`make test-spark`): 30 passed in 27.23 s, 29 s as a command; the container
    peaked at 1,225,322,496 bytes;
  - integration without Spark (`-m "integration and not spark"`): 66 passed in 228.17 s;
  - integration with Spark (`-m "integration and spark"`): 22 passed in 542.86 s. They start 19
    Spark containers, one at a time, which used between 176 and 1,517 MiB.
- **CI,** run 47610432464 on GitHub at commit 88a6a86, 2026-12-06: `unit` 27 s, `integration`
  4 min 59 s, `spark` 7 min 29 s (each job from its start to its end).
- **The suites again, 2026-12-08,** after the final review's fixes, at commit 0f363d4, each run
  alone on this machine, pytest's own times (all but `make test` ran just before the last edit
  of that commit, the wording of one refusal message). The figures above, of 2026-12-06, are the
  earlier sample.
  - unit (`make test`): 173 passed in 6.06 s;
  - in the image (`make test-spark`): 35 passed in 31.85 s;
  - integration without Spark (`-m "integration and not spark"`): 66 passed in 176.49 s;
  - integration with Spark (`-m "integration and spark"`): 25 passed in 543.10 s. They started
    22 Spark containers, one at a time, counted with
    `docker events --filter type=container --filter event=start` streaming during the run.
- **The `spark` CI job as tests were added,** each job from its start to its end: 10 min 1 s at
  3f4435b (run 47670795275, 2026-12-06), 10 min 22 s at e44d0b6 (run 48066479003, 2026-12-08)
  and 11 min 42 s at baf1438 (run 48080380214, 2026-12-08), within its 20-minute limit.
- **CI at commit 0f363d4,** run 48097653258 on GitHub, 2026-12-08: `unit` 23 s, `integration`
  4 min 45 s, `spark` 9 min 50 s (each job from its start to its end).
- **The two suites that grew afterwards, 2026-12-11,** at commit 87b31e5, the merged state, which
  added one unit test and four integration tests without Spark. Each ran alone, pytest's own
  times, with other work open on the machine and the services started minutes before:
  - unit (`make test`): 174 passed in 9.18 s;
  - integration without Spark (`-m "integration and not spark"`): 70 passed in 257.24 s.

  The in-image tests (35) and the integration tests with Spark (25) did not change and were not
  run again.
- **CI at commit 87b31e5,** run 48128321299 on GitHub, 2026-12-08: `unit` 27 s, `integration`
  4 min 40 s, `spark` 11 min 39 s (each job from its start to its end).

### A test session leaves no file (2026-12-08)

The bucket's top-level folders were listed before and after one integration test session, and
the session's folder was measured after its teardown. The store was only read, through
SeaweedFS's shell:

```bash
printf 'fs.ls /buckets/lakehouse\nfs.du /buckets/lakehouse\n' | docker compose exec -T seaweedfs weed shell
uv run pytest tests/integration/test_sync.py -m integration -q
printf 'fs.ls /buckets/lakehouse\nfs.du /buckets/lakehouse\n' | docker compose exec -T seaweedfs weed shell
printf 'fs.du /buckets/lakehouse/test_98f1b713\nfs.tree /buckets/lakehouse/test_98f1b713\n' | docker compose exec -T seaweedfs weed shell
```

- **The session,** from 15:28:02 to 15:28:17 UTC: 9 passed in 11.05 s, in the throwaway warehouse
  `test_98f1b713`.
- **The top-level folders** afterwards were those of before and `test_98f1b713`. The bucket held
  11,629,207,293 bytes before and after.
- **`test_98f1b713` after the teardown:** `fs.du` gave 0 bytes and `fs.tree` "37 directories, 0
  files". The catalog's warehouses were `lakehouse`, `lakehouse_climate` and `lakehouse_full`.
- The same module, run a minute earlier, left the same: `test_9ef8a37b`, 0 bytes, 37
  directories, 0 files. Four sessions of the Spark modules earlier that day left no top-level
  folder at all; why the filer keeps a session's empty directories one time and not another is
  not known. Three older `test_<hex>` folders, from sessions before that day, held 0 bytes too.

### Not measured on 2026-12-06

- The climate job with other Spark settings (more cores, a larger heap, another number of shuffle
  partitions), and where its 80 minutes go.
- DuckDB in one statement with fewer threads or more memory.
- Maintenance with the default retention on a warehouse that daily refreshes have written to for
  more than 7 days.
- Orphan removal on real data: the practice warehouse had no orphan file.
- Whether SeaweedFS's own vacuum always follows a large delete, and how soon.
- A Spark task running across the moment its credentials expire, as opposed to a job that runs
  longer than their lifetime.

## A real increment: not measured on 2026-12-02

The plan was one `make load` on the main warehouse right after NOAA's daily republish, to apply a
real day of changes as an increment, then one `make compact`. It did not happen: NOAA did not
republish in time.

- NOAA's 2026 files were listed every 10 minutes from 08:13 to 11:23 UTC (`aws s3api
  list-objects-v2 --no-sign-request --bucket noaa-ghcn-pds --prefix parquet/by_year/YEAR=2026/`),
  and once more at 11:30:13. The newest `LastModified` of a 2026 file stayed
  2026-12-01T09:15:12Z, and of a 2025 file 2026-12-01T09:16:15Z: the files the main warehouse was
  loaded from at 05:12.
- So `make load` and `make compact` were not run, and the main warehouse is unchanged since the
  runs above. How long a real increment takes, what it writes per table, and what compaction then
  does remain unmeasured.

## Not measured

- A daily refresh that applies a real change: how long it takes and how many bytes it adds. The
  one real day above was computed, not applied, and NOAA had not republished by 11:30 UTC on
  2026-12-02, when it was to be run.
- A dbt build over the full history.
- A DuckDB run that outlasts the one-hour storage credentials. Two Spark runs did, on
  2026-12-06 ([the climate job](#the-climate-job-over-the-full-history)).
- Memory between samples, which were 10 to 13 seconds apart.
- How much of each load's time is the network to NOAA's bucket and how much is DuckDB.
