# Operations

The runbook: setting up a machine, running the lakehouse day to day, loading and backfilling,
maintenance, looking inside, and what to do when something fails. How the parts work is in
[architecture.md](architecture.md); measured times and sizes are in
[measurements.md](measurements.md).

Three warehouses exist on the measured machine: `lakehouse`, the main one (2024 to 2026, every
layer), `lakehouse_full` (the full history, RAW only), and `lakehouse_climate` (the climate job's
tables). `lakehouse_full` is kept as the evidence for the full-history measurement: read it, don't
write to it. Commands that write to `lakehouse` change what [measurements.md](measurements.md)
describes.

## First-time setup

You need:

- Linux on x86-64. The driver manifest names `linux_amd64`, and `scripts/setup_driver.py` refuses
  anything else.
- Docker with Compose, [uv](https://docs.astral.sh/uv/) and `openssl`.
- Network access to the image registries, GitHub (the DuckDB library), DuckDB's extension
  repository (`httpfs` and `iceberg` are installed on first use) and NOAA's bucket.
- `seaweedfs.localhost` resolving to loopback on the host, because the catalog hands that endpoint
  to every client. Check with `getent hosts seaweedfs.localhost`; if it prints nothing, add
  `127.0.0.1 seaweedfs.localhost` to `/etc/hosts`.
- Memory: the default build needs about 3 GiB for DuckDB next to about 2 GiB for SeaweedFS
  ([measurements](measurements.md#memory)). A Spark job's container is limited to
  `LAKEHOUSE_SPARK_MEMORY` ([Settings](#settings)).
- For the Spark jobs only: the Spark image, `make spark-image`. It starts from the official Spark
  image, which the first build pulls. The climate job also needs free disk for Spark's working
  files ([The climate job](#the-climate-job)).

Then, from the repository:

```bash
make setup   # .env (once, kept afterwards), uv sync, libduckdb 2.0.1 and its driver manifest
make up      # Postgres, Lakekeeper, SeaweedFS; bootstraps the catalog; creates the warehouse lakehouse
make load    # NOAA 2024 to the current year and the reference tables into RAW, then every dbt model
make dev     # the Dagster UI on http://127.0.0.1:3000
make spark-image   # optional: the Spark image, for make maintain, make climate and the Spark tests
```

- **`make setup`** runs `scripts/setup_env.sh`, `uv sync` and `scripts/setup_driver.py`. The first
  writes `.env` with five random secrets (mode 600) and keeps an existing file ("`.env` already
  exists, keeping it"). The last does nothing when the driver is already in place. Safe to run
  again.
- **`make up`** starts `db`, `lakekeeper` and `seaweedfs`, waits until they are healthy, then runs
  the one-shot `lakekeeper-setup` in the foreground. It is safe to run again: the setup prints
  "catalog already bootstrapped" and "warehouse lakehouse already exists".
- **`make load`** runs three `dg launch` commands with `DAGSTER_HOME=.dagster_home`:
  `raw/ghcn_daily` over `2024...<current UTC year>` in one run; the four reference tables in one
  run; then `group:transform`, the dbt build. A failed run stops the rest. How long it took and what
  it wrote: [measurements](measurements.md#default-years-2024-to-2026-make-load).
- **Checks:** `uv run dg check defs` loads the code location; `uv run dg list defs` lists the
  assets, checks, jobs, schedules, sensors and resources.

## Daily operation

`make dev` runs `dg dev` with `DAGSTER_HOME=.dagster_home`, where the run history lives. The UI is
on http://127.0.0.1:3000, Dagster's default host and port. Schedules and sensors run only while it
runs, and only once switched on in the UI:

- the schedules `daily_refresh` and `daily_reference_refresh`, and the sensor
  `default_automation_condition_sensor`, for the daily refresh;
- the schedule `weekly_compaction`, for compaction;
- the schedule `weekly_spark_maintenance`, for snapshot expiry and orphan files.

| When (UTC) | What runs |
|---|---|
| Every day at 12:00 | `daily_refresh` launches one run of `raw/ghcn_daily` for the previous and the current year; `daily_reference_refresh` launches one run of the four reference tables. The run queue runs them one after the other. |
| After each RAW run | The sensor requests the dbt models whose RAW parents were updated and passed their checks. That is one dbt build, or two when a tick fell between the RAW runs. |
| Sundays at 03:00 | `weekly_compaction` runs `compaction_job`: compaction where a partition needs it. |
| Sundays at 04:00 | `weekly_spark_maintenance` runs `spark_maintenance_job`, one hour after compaction: what `make maintain ARGS=--apply` does, on every table. It logs the same line per table. |

- **Why 12:00:** NOAA's files carried 09:00 to 10:00 UTC timestamps on the days checked
  ([measurements](measurements.md), first section).
- **A missed day needs no backfill.** Each sync covers a whole year, so the next run catches up.
  Years before the previous one change only when backfilled.
- **Switching on `weekly_spark_maintenance`** is the owner's go for expiry on `lakehouse` under
  the retention settings ([Snapshot expiry and orphan files](#snapshot-expiry-and-orphan-files)).
  Every Sunday it expires the snapshots the retention lets go and removes the orphan files: time
  travel to those snapshots is given up for good. Like every schedule, it runs only while
  `make dev` is up and it is switched on. It needs Docker and the Spark image
  (`make spark-image`). The runner takes the writer lock. A compaction run still going at 04:00
  finishes first: the run queue holds this one. On `lakehouse` today the default retention would
  free no data file ([README](../README.md#known-limitations)). The snapshot of `raw.ghcn_daily`
  that [EXERCISES.md](../EXERCISES.md) exercise 1 reads, the last one before the stray loads'
  `DELETE`, expires once the table has 5 newer snapshots (the `DELETE` and 4 from daily
  refreshes) and it is 7 days old (reasoning from the rule).
- **On 1 January**, restart `make dev`. The year partitions are fixed when the code location loads,
  so a `make dev` started in the old year keeps syncing only the last year it knows. The new year
  is skipped with a warning until NOAA publishes files for it.
- **`make load` while `make dev` runs** has not been tried. The writer lock keeps them from
  writing at the same time, but both use `.dagster_home`'s storage
  ([postponed](postponed.md#smaller-items)).

## Loading and backfilling

| Command | What it does |
|---|---|
| `make load` | The default years and the reference tables, then every dbt model ([First-time setup](#first-time-setup)) |
| `make backfill YEARS=1990...1999` | `raw/ghcn_daily` over a range of years, in one run, year by year, one commit each. Add `WAREHOUSE=<name>` for another warehouse. |
| `make backfill-all WAREHOUSE=<name>` | Every year NOAA publishes, one run per range of consecutive years (what `lakehouse_full` holds) |

- **The range** is `<first>...<last>` (`dg launch --partition-range`). Every year must be a
  partition: 1750 to the current UTC year.
- **In the main warehouse,** dbt builds STAGING and MARTS from all of RAW on the next build, merging
  row by row. A few years are fine there; large ranges belong in a second warehouse. After a large
  backfill into a warehouse that has dbt models, rebuild with `make full-refresh` rather than a
  merge ([dbt.md](dbt.md#--full-refresh)).
- **A year without files** fails the run with `SourceError` ("year 1751: no source files: ..."),
  except the current UTC year, which is skipped. NOAA has no files for 1751 to 1762
  ([measurements](measurements.md#noaa-has-no-files-for-1751-to-1762)), which is why
  `make backfill-all` exists.
- **`make backfill-all`** lists the years the source has files for, launches
  `dg launch --assets raw/ghcn_daily --partition-range <first>...<last>` for each range of
  consecutive years, and stops at the first range that fails ("`<first>...<last>` failed with exit
  code `<n>`; later ranges were not launched."). It refuses the main warehouse unless
  `ARGS=--into-main` is given, and says how to use a second one. `ARGS=--dry-run` prints the plan
  ("`<root>: <n> years with files, in <k> ranges: ...`") and launches nothing; it needs no flag for
  the main warehouse. A source that lists no years fails with "... is GHCN_SOURCE_ROOT right?".
- **A run that fails part-way** keeps the years before the failure: each was its own commit. Dagster
  records no materialization for them ([postponed](postponed.md#smaller-items)). Launching the same
  range again compares those years and writes nothing for them.

## Second warehouses

```bash
make warehouse NAME=<name>   # letters, digits, '_' and '-'; safe to run twice
```

It runs `scripts/lakekeeper_setup.sh NAME` in Compose: the same storage profile as `lakehouse`,
with the bucket prefix `NAME/`.

- **`make backfill` and `make backfill-all`** take `WAREHOUSE=<name>`. For any warehouse but
  `lakehouse` they set `LAKEHOUSE_WAREHOUSE=<name>` and
  `DAGSTER_HOME=.dagster_homes/<name>`, with a copy of `.dagster_home/dagster.yaml`, so the main
  Dagster instance's partitions keep matching the main warehouse.
- **Everything else** takes the warehouse from `LAKEHOUSE_WAREHOUSE`: `env LAKEHOUSE_WAREHOUSE=<name>
  uv run python` for queries, the dbt wrapper, `make compact`, `make full-refresh`. `make load` and
  `make dev` always use `.dagster_home`; to run Dagster against another warehouse, set
  `DAGSTER_HOME` too, as [EXERCISES.md](../EXERCISES.md) exercise 0 does for its practice
  warehouse.
- **Which warehouses exist:** `curl -fsS http://127.0.0.1:8181/management/v1/warehouse`.
- **Removing one:** there is no Make target. The integration tests' teardown drops every table
  with purge and every namespace through the catalog, reclaims the folders of tables dropped
  with DuckDB, then deletes the warehouse (`purge_tables`, `reclaim` and `delete_warehouse`,
  [development.md](development.md#the-test-warehouse)): the catalog deletes the dropped tables'
  files. Lakekeeper refuses to delete a warehouse while a purge is unfinished (409,
  `WarehouseHasUnfinishedTasks`). `purge_tables` refuses `lakehouse` and the climate warehouse
  (`LAKEHOUSE_CLIMATE_WAREHOUSE`, default `lakehouse_climate`) unless called with
  `allow_main=True`. In the tests the throwaway warehouse is the climate job's target too, so
  their fixtures pass it.
  [EXERCISES.md](../EXERCISES.md#when-you-are-done) removes its practice warehouse the same way,
  so it leaves no file in the bucket.

## Compaction

```bash
make compact              # the tables that need it, and why
make compact ARGS=--all   # every maintained table, every file
```

`python -m mini_lakehouse.maintenance` checks the four maintained tables
(`raw.ghcn_daily`, `staging.stg_ghcn__observations`, `marts.fct_daily_weather`,
`marts.fct_station_month`) in the warehouse `LAKEHOUSE_WAREHOUSE` names. It prints one line per
table, in one of these forms:

```
lake.raw.ghcn_daily: no compaction needed
lake.marts.fct_station_month: skipped, the table does not exist yet
lake.marts.fct_daily_weather: data files <n> -> <n>, delete files <n> -> <n>, <bytes> bytes rewritten, every file into the default partition spec (<reasons>)
```

", every file into the default partition spec" appears when the whole table was rewritten. The
reasons are the rules a partition crossed, such as `1 data file of an older partition spec` or
`2 partitions with at least 10% of their rows deleted`. A forced run (`ARGS=--all`) on a table
that crosses no rule shows `(forced)` instead.
Real runs: [measurements](measurements.md#compaction-make-compact).

- **When a table needs it,** and why the rule is per partition:
  [architecture.md](architecture.md#compaction-and-storage-growth). The thresholds are
  `LAKEHOUSE_COMPACT_DELETE_SHARE`, `LAKEHOUSE_COMPACT_DELETE_FILES` and
  `LAKEHOUSE_COMPACT_SMALL_FILES` ([Settings](#settings)).
- **What it costs:** every rewrite leaves the replaced files in the store
  ([measurements](measurements.md#what-a-round-costs-and-the-thresholds-after-the-final-review)).
  `ARGS=--all` rewrites every file of all four tables.
- **A lone data file keeps its delete files.** The rewrite, as `make compact` calls it, never
  rewrites a partition's single data file, so such delete files do not count, and reads still
  apply them ([measurements](measurements.md#why-a-lone-data-file-keeps-its-delete-files)).

## Snapshot expiry and orphan files

```bash
make maintain                                   # what expiry would free, and the orphan files
make maintain ARGS=--apply                      # expire the snapshots, remove the orphan files
make maintain ARGS="--keep 1 --tables marts.fct_daily_weather"   # another retention, one table
```

`python -m mini_lakehouse.spark_runtime maintain` runs `spark/jobs/maintenance.py` in the Spark
container, on the warehouse `LAKEHOUSE_WAREHOUSE` names. Build the image first with
`make spark-image`. How the job works: [architecture.md](architecture.md#snapshot-expiry-and-orphan-files).
It prints one line per table, then the total:

```
raw.ghcn_daily: <n> snapshots; expiry would free <n> files, <bytes> bytes; <n> orphan files to remove
Total, <n> tables: expiry would free <n> files, <bytes> bytes; <n> orphan files to remove. A dry run: nothing was changed (--apply deletes them).
```

With `--apply` a line reads `raw.ghcn_daily: <before> -> <after> snapshots; expiry freed <n>
files, <bytes> bytes; <n> orphan files removed`.

- **The audit and the dry run.** Without `--apply` the job only reads: for each table, the
  snapshots that would expire and the data and delete files that only they reference, with their
  bytes, and the orphan files that a removal would take. It takes no lock.
- **The retention** comes from three settings ([Settings](#settings)): a snapshot older than
  `LAKEHOUSE_EXPIRE_DAYS` (default 7) expires, except a table's newest `LAKEHOUSE_EXPIRE_KEEP`
  (default 5); an orphan file older than `LAKEHOUSE_ORPHAN_DAYS` (default 3) is removed.
- **`--apply`** takes the writer lock, refuses a warehouse on the read-only list
  (`LAKEHOUSE_READ_ONLY_WAREHOUSES`), expires the snapshots and removes the orphan files. Time
  travel to an expired snapshot is gone for good: `AT (VERSION => <id>)` then fails with "Could
  not find snapshot". On `lakehouse` this deletes files of the main warehouse: run it there only
  when the owner asks (rule 9 in `CLAUDE.md`). The weekly schedule does the same once the owner
  switches it on ([Daily operation](#daily-operation)).
- **A one-off retention.** `--older-than <ISO time>` and `--keep <n>` replace the expiry cutoff
  and the count for one run, `--orphans-older-than <ISO time>` the orphan cutoff. A time without
  a zone is UTC. `--keep` is at least 1: Iceberg always keeps a table's current snapshot.
- **On `lakehouse`, a one-off retention needs `--allow-main`.** With `--apply` on the main
  warehouse, any of `--older-than`, `--keep`, `--orphans-older-than` and `--tables` is refused
  before anything starts, unless `--allow-main` is given too (`allow_main=True` in
  `spark_runtime.maintain`): the snapshots such a run lets go are gone for good. A dry run, a
  plain `--apply` and the weekly schedule use the retention settings and need no flag. The flag
  guards the one-off options only: changing the settings themselves (`LAKEHOUSE_EXPIRE_DAYS`,
  `LAKEHOUSE_EXPIRE_KEEP`, `LAKEHOUSE_ORPHAN_DAYS`) changes what every applied run lets go, on
  `lakehouse` too, with no flag. The
  refusal: `ValueError: Refused: lakehouse is the main warehouse: the one-off options <options>
  replace its retention settings for this run, ...`.
- **Some tables only.** `--tables raw.ghcn_daily,marts.fct_daily_weather` limits the run to
  those. A name the warehouse does not have stops the run before any table is touched, and the
  message lists the tables there are.
- **The check after expiry.** With `--apply` the job fails if Iceberg's procedure deleted another
  number of data and delete files than the audit predicted, and names each such table with both
  numbers. The deletions are done by then. The job prints its result line before the check, so
  the error (`SparkJobFailed`) still carries the whole result, the record of what was deleted.
- **Measured** on a practice warehouse with the default years, with the largest possible effect:
  [measurements](measurements.md#maintenance-on-a-practice-warehouse). On `lakehouse` it was
  applied once, by hand, on the owner's word: to `marts.fct_daily_weather` and
  `staging.stg_ghcn__observations` with `--keep 1`, and it freed exactly the 2 files its audit
  predicted
  ([measurements](measurements.md#the-steps-on-lakehouse-and-the-rest-of-the-bucket-2026-12-06-to-2026-12-08)).
  That was before `--allow-main` existed; the same command now needs it. The default retention
  has not run there.

## Reclaiming dead folders

```bash
make reclaim                                             # list the dead folders of LAKEHOUSE_WAREHOUSE
make reclaim ARGS=--apply                                # have the catalog delete them
make reclaim ARGS=--list-deleted                         # list the folders of deleted warehouses
make reclaim ARGS="--deleted-warehouse <name>"           # list one deleted warehouse's folders
make reclaim ARGS="--deleted-warehouse <name> --apply"   # and have the catalog delete them
```

`python -m mini_lakehouse.reclaim` (`src/mini_lakehouse/reclaim.py`) frees storage through the
catalog: Lakekeeper deletes a table's folder when the table is dropped with purge. It uses no
storage key, and reads the bucket only through SeaweedFS's shell (`fs.ls`, `fs.du`).

- **A dead folder.** Every table and every view has a folder of its own under its warehouse's
  prefix (`warehouse/<uuid>/` in `lakehouse`). A folder is dead when no table or view of the
  warehouse is there. DuckDB's `DROP TABLE` asks the catalog for no purge, so a table dropped with
  DuckDB, or by dbt (a `--full-refresh` drops the old table), leaves its folder and every file in
  it.
- **A deleted warehouse's folder.** A top-level folder of the bucket that no warehouse has as its
  prefix. Deleting a warehouse deletes no file.
- **The dry run** (no `--apply`) only reads: the catalog's warehouses, tables and views, and the
  filer. It prints one line per dead folder that holds bytes, then a count and a total:

  ```
      <bytes>  /buckets/lakehouse/warehouse/<uuid>
  <n> folders dead (nothing was changed; --apply reclaims them), <total> bytes
  ```

  A folder without a metadata file ends with `(no metadata file: remove by hand)`. Folders of
  0 bytes are not listed: the filer keeps a purged table's empty directories. `--list-deleted`
  prints the same kind of list for deleted warehouses' folders, each line ending with
  `(reclaim it with --deleted-warehouse <name> --apply)`.
- **Refused: a warehouse with nested namespaces** (such as `a.b`). The catalog lists a nested
  namespace only under its parent, and the reclaim reads only top-level namespaces, so the
  tables in it would look dead. Neither the dry run nor `--apply` goes on.
- **`--apply`** refuses a warehouse on the read-only list (`LAKEHOUSE_READ_ONLY_WAREHOUSES`,
  default `lakehouse_full`) and holds the writer lock. For each dead folder with a metadata file,
  one at a time, it registers the folder's newest `*.metadata.json` as a table `reclaim.r<n>`,
  checks that the table's location is that folder, drops the table with purge, and waits until
  the folder holds 0 bytes, for up to 10 minutes. At the end it removes the namespace `reclaim`
  and lists the dead folders that are left. On `lakehouse` this deletes files of the main
  warehouse: run it there only when the owner asks (rule 9 in `CLAUDE.md`).
- **The catalog's own refusals,** seen on Lakekeeper 0.15.1: it does not register a metadata file
  whose table UUID belongs to a live table (409, `AlreadyExistsException`), nor one whose location
  overlaps that of a table whose purge is still queued (409, `LocationAlreadyTaken`). A folder of
  the second kind counts as reclaimed once the queued purge has emptied it.
- **`--deleted-warehouse NAME`** refuses a live warehouse, a name on the read-only list,
  `lakehouse`, and a name that is a live warehouse's prefix or overlaps one (such as `warehouse`):
  the new warehouse would see that warehouse's tables as dead folders. With `--apply` it takes the
  writer lock, checks the name again, creates a warehouse `NAME` as `make warehouse` does
  (`docker compose run --rm -T lakekeeper-setup NAME`), so its prefix is `NAME/`, reclaims its
  folders as above, and deletes the warehouse again, also when the reclaim fails. If the
  warehouse `NAME` then has another prefix, it was not created by the reclaim: it stops and
  leaves that warehouse alone. The option takes several names.
- **A refusal ends the command with one line on stderr and exit code 2,** with no traceback: a
  warehouse on the read-only list, a live warehouse's name, nested namespaces, a folder shared
  with another warehouse, a namespace `reclaim` that already exists. An error from the catalog
  (`CatalogError`) or from SeaweedFS's shell (`StoreError`) ends it the same way. A folder that
  did not empty in time still ends it with a `TimeoutError` (below).
- **Run on the real bucket** on the owner's word: `lakehouse`'s 11 dead folders in 1 min 38 s,
  then the 120 folders of deleted warehouses, in two runs; the second, over 17 of them, took
  about 6 seconds per table folder
  ([measurements](measurements.md#the-steps-on-lakehouse-and-the-rest-of-the-bucket-2026-12-06-to-2026-12-08)).

**Left for removal by hand:**

- **A dead folder with no metadata file.** The catalog cannot register it. Check what it holds
  with `fs.du <path>`, then remove it with `fs.rm -r <path>` in
  `docker compose exec seaweedfs weed shell`, as a step of its own.
- **A folder the purge did not empty in time.** The reclaim stops with a `TimeoutError` that
  names it; the table is already dropped. Run the dry run again later: if the folder still holds
  bytes and a metadata file, `--apply` tries again; if not, remove it by hand as above.
- **A namespace `reclaim` left by a reclaim that was killed part-way.** The next `--apply` refuses
  to start. A table `reclaim.r<n>` in it was registered from a dead folder. A drop with purge
  deletes the table's location, so check first, as the reclaim does, that the location lies in
  this warehouse's own folder and is a dead folder: no other table or view is there. In
  `uv run python`, with the same `LAKEHOUSE_WAREHOUSE`:

  ```python
  from mini_lakehouse import catalog, store
  from mini_lakehouse.reclaim import dead_folders, warehouse_folder
  from mini_lakehouse.settings import Settings

  settings = Settings.from_env()
  [t for t in catalog.tables(settings) if t[0] == "reclaim"]          # what is in it
  live = [catalog.table_location(settings, ns, t) for ns, t in catalog.tables(settings) if ns != "reclaim"]
  live += [catalog.view_location(settings, ns, v) for ns, v in catalog.views(settings)]
  location = catalog.table_location(settings, "reclaim", "r0")        # each r<n>, one by one
  store.to_filer_path(location).startswith(warehouse_folder(settings) + "/")   # True: in this warehouse
  dead_folders(live, [location])                                       # [location]: a dead folder
  catalog.drop_table(settings, "reclaim", "r0", purge=True)           # only then
  catalog.drop_namespace(settings, "reclaim")
  ```

  If the first check gives `False`, the location is outside this warehouse's folder; if
  `dead_folders` gives `[]`, it is or holds a live table's or view's folder. Either way drop
  that `r<n>` with `purge=False`, which deletes no file. Then run `--apply` again. The lines up to
  `dead_folders` were run read-only on `lakehouse`, which had no namespace `reclaim`; the drops
  were not run here.
- **A warehouse `NAME` left by a `--deleted-warehouse NAME --apply` that was stopped part-way.**
  Seen once, after a run was stopped from outside
  ([measurements](measurements.md#the-steps-on-lakehouse-and-the-rest-of-the-bucket-2026-12-06-to-2026-12-08)):
  the warehouse made for the reclaim was still there, with the namespace `reclaim`, empty, and
  dead folders. It is now a live warehouse, so `--deleted-warehouse NAME` refuses it (from the
  code, `_refuse_live`). With
  `LAKEHOUSE_WAREHOUSE=NAME`, empty and drop the namespace as above, run
  `make reclaim ARGS=--apply`, then delete the warehouse: `catalog.delete_warehouse("NAME")` in
  `uv run python`.

## Disk space and the vacuum

Expiry, orphan removal and the catalog's purge free logical bytes at once: `fs.du` of the folder
falls. The disk bytes do not. SeaweedFS keeps objects in volume files of at most 1024 MB, and a
delete only marks bytes in a volume as garbage. A volume file shrinks when the volume is vacuumed
([measurements](measurements.md#disk-space-the-vacuum)).

```bash
echo "volume.list" | docker compose exec -T seaweedfs weed shell   # each volume: Size, DeletedByteCount
docker compose exec -T seaweedfs du -sb /data                      # the disk bytes
printf 'lock\nvolume.vacuum -collection lakehouse -volumeId 14,15\nunlock\n' | docker compose exec -T seaweedfs weed shell
```

- **The vacuum is the owner's to run** (Spark spec, section 5). The volumes hold every
  warehouse's files, `lakehouse_full`'s included. Before and after, check `lakehouse_full`: its
  row count (3,260,473,317) and its folder's size, `fs.du /buckets/lakehouse/lakehouse_full`
  (10,005,962,245 bytes).
- **It needs the shell's lock.** Without `lock`, `volume.vacuum` answers
  `error: need to run "lock" first to continue` and does nothing. The `unlock` at the end
  releases it.
- **Which volumes:** the IDs above are those of the measured run. Take the ones whose
  `DeletedByteCount` is a large share of their `Size` in `volume.list`. Without `-volumeId`,
  `volume.vacuum` takes every volume whose garbage is above `-garbageThreshold`, 0.3 by default
  (read in `volume.vacuum -h`; not run that way).
- **SeaweedFS vacuums by itself, at least sometimes.** 14 minutes after a large delete, its log
  showed "Vacuum task completed successfully" with nobody running a command
  ([measurements](measurements.md#disk-space-the-vacuum)). After the reclaim on `lakehouse` it
  vacuumed 9 minutes later, and the disk bytes fell with no vacuum run by hand
  ([measurements](measurements.md#the-steps-on-lakehouse-and-the-rest-of-the-bucket-2026-12-06-to-2026-12-08)).
  Whether it always does, and how soon, is not known.

## The climate job

```bash
make warehouse NAME=lakehouse_climate   # once, before the first run
make climate                            # station_month and station_normal, into lakehouse_climate
make climate-check                      # Spark's months against dbt's, on lakehouse's RAW
```

`python -m mini_lakehouse.spark_runtime climate` runs `spark/jobs/climate.py` in the Spark
container. Build the image first with `make spark-image`. How the job works:
[architecture.md](architecture.md#the-climate-job).

- **What it reads and writes.** It reads RAW (`raw.ghcn_daily`) of `LAKEHOUSE_CLIMATE_SOURCE`
  (default `lakehouse_full`) and writes `climate.station_month` and `climate.station_normal`
  (1991 to 2020) in `LAKEHOUSE_CLIMATE_WAREHOUSE` (default `lakehouse_climate`)
  ([Settings](#settings)). It takes the writer lock, and refuses a target on the read-only list
  (`LAKEHOUSE_READ_ONLY_WAREHOUSES`). It never writes to its source.
- **What it prints:**

  ```
  Source: <n> rows in raw.ghcn_daily (its current snapshot's total-records)
  station_month: <n> rows; <n> inserted, <n> updated, <n> deleted; created in snapshot <id>
  station_normal: <n> rows; 0 inserted, 0 updated, 0 deleted; nothing to write
  ```

  A table it changed ends with `created in snapshot <id>` or `merged in snapshot <id>`; one it
  left alone ends with `nothing to write`.
- **Its plan.** `make climate ARGS=--explain` also prints, after those lines, Spark's physical
  plan of the monthly query from RAW, as `explain()` gives it before the query runs: the scan of
  `source.raw.ghcn_daily` with the filters it takes, and a shuffle (`Exchange hashpartitioning`)
  before each of the two groupings, by station-day and by station-month. The job runs as
  without the flag. [EXERCISES.md](../EXERCISES.md) exercise 11 reads it.
- **A rerun** writes only what changed since the last one, in one `MERGE` per table. With
  nothing changed it writes no snapshot.
- **What it costs** over the full history, at the default settings: about 80 minutes (a rerun
  with nothing changed takes as long), and up to 57.9 GB of Spark's working files on the host's disk
  while it runs ([measurements](measurements.md#the-climate-job-over-the-full-history)). The
  working files are in the container's writable layer and go with the container. Check the free
  disk space before a run.
- **It holds the writer lock for the whole run,** so about 80 minutes over the full history. A
  writer that starts meanwhile waits up to 10 minutes for the lock, then fails with
  `TimeoutError`. The daily refresh's RAW runs at 12:00 UTC retry that error three times, so they
  fail after about 40 minutes ([postponed](postponed.md#smaller-items), "Retries that cannot
  help"; from the code, not run), and the next day's refresh catches up. Do not start
  `make climate` shortly before 12:00 UTC.
- **A change to the tables' columns** in `spark/jobs/weather.py` does not reach existing tables:
  the job creates a table only when it is missing, and afterwards compares its result with the
  table column by column, by name. A new column there makes that comparison fail (reasoning from
  `changes` in `weather.py`; not run). Drop both tables with purge, then run `make climate`
  again, which builds them from scratch. In `env LAKEHOUSE_WAREHOUSE=lakehouse_climate uv run
  python`, with no Spark job running:

  ```python
  from mini_lakehouse import catalog
  from mini_lakehouse.settings import Settings

  settings = Settings.from_env()
  catalog.drop_table(settings, "climate", "station_month", purge=True)
  catalog.drop_table(settings, "climate", "station_normal", purge=True)
  ```

  The same holds for `climate_check.station_month`.
- **A source without RAW** stops the job before it writes anything: `Refused: there is no table
  source.raw.ghcn_daily to read. ...`.
- **A source that would empty a table** stops it too, as the sync's guard does in RAW. Before
  each `MERGE`, the job counts the rows the change set deletes. More than
  `LAKEHOUSE_MAX_DELETE_SHARE` (default 5%) of the table's rows stops it, before it writes to that
  table or to a later one: `Refused: <table>: <n> of <m> rows would be deleted (guard: 5%).
  Nothing was written to it or to a later table. ...`. Check the source warehouse first: with
  `LAKEHOUSE_CLIMATE_SOURCE=lakehouse` and the default target, the job would replace the full
  history's months with 2024 to 2026's (reasoning, not run). If the deletions are real, run once with
  `ARGS=--allow-mass-delete` (`make climate` and `make climate-check`), or
  `climate(..., allow_mass_delete=True)`.

**The cross-check.** `python -m mini_lakehouse.climate_check` runs the job's monthly half over
the RAW of `LAKEHOUSE_WAREHOUSE` (default `lakehouse`, only read) into the namespace
`climate_check` of `LAKEHOUSE_CLIMATE_WAREHOUSE`, under the writer lock. It then compares that
`station_month` with the same warehouse's `marts.fct_station_month` in DuckDB, and prints
`<n> station-months compared, <n> differ`. It exits 1 if any station-month differs: one that only
one table has, a count or snow total that differs, or an average or precipitation total more
than 1e-9 relative apart. Each run replaces what the last one left in `climate_check` by a
`MERGE`, as above.

## Full refresh

```bash
make full-refresh
```

It runs `uv run python -m mini_lakehouse.dbt_runtime build --full-refresh`, which rebuilds every
model from scratch. Use it after a large backfill. After adding a column to a model, rebuild only
that model and its children:
`uv run python -m mini_lakehouse.dbt_runtime build --full-refresh --select <model>+`.

What a full refresh does to each table, and what it costs in storage and compaction:
[dbt.md](dbt.md#--full-refresh). Its output appears only when dbt exits.

## Settings

Everything is read from the environment by `Settings.from_env()` (`src/mini_lakehouse/settings.py`).
Prefix a command with `env NAME=value` to change one.

| Variable | Default | What it controls |
|---|---|---|
| `LAKEHOUSE_CATALOG_URI` | `http://localhost:8181/catalog` | The Iceberg REST endpoint, for Python and dbt |
| `LAKEHOUSE_WAREHOUSE` | `lakehouse` (empty also means `lakehouse`) | The warehouse every command uses |
| `GHCN_SOURCE_ROOT` | `s3://noaa-ghcn-pds` | Where NOAA's files are read; a local folder in NOAA's layout works too |
| `LAKEHOUSE_MEMORY_LIMIT` | `3GB` | DuckDB's memory limit, in Python and in dbt |
| `LAKEHOUSE_THREADS` | `4` | DuckDB's threads, in Python and in dbt. At 3GB, 6 threads ran dbt's `unique` test on `fct_daily_weather` out of memory in 3 of 4 runs ([measurements](measurements.md#why-the-dbt-build-ran-out-of-memory-and-the-fix)). |
| `LAKEHOUSE_LOCK_PATH` | `.lakehouse.lock` in the repository | The writer lock file |
| `LAKEHOUSE_MAX_DELETE_SHARE` | `0.05` | The sync's guard: the largest share of a scope's live rows one sync may mark deleted. The climate job's guard too: the largest share of a table's rows one run may delete ([The climate job](#the-climate-job)). |
| `LAKEHOUSE_COMPACT_DELETE_SHARE` | `0.10` | A partition needs compaction when its position-delete rows reach this share of its data rows |
| `LAKEHOUSE_COMPACT_DELETE_FILES` | `100` | ... or when it holds this many delete files |
| `LAKEHOUSE_COMPACT_SMALL_FILES` | `100` | ... or more than this many data files under 16 MiB |
| `LAKEHOUSE_EXPIRE_DAYS` | `7` | Spark's maintenance expires a snapshot committed more than this many days ago ... |
| `LAKEHOUSE_EXPIRE_KEEP` | `5` | ... but never one of a table's newest this many |
| `LAKEHOUSE_ORPHAN_DAYS` | `3` | It removes a file that no metadata references once the file is this many days old |
| `LAKEHOUSE_SPARK_MEMORY` | `3g` | The Spark container's memory limit; it gets no swap beyond it |
| `LAKEHOUSE_SPARK_HEAP` | `1g` | The Spark driver's heap (`--driver-memory`), inside that limit |
| `LAKEHOUSE_SPARK_CORES` | `2` | N in `local[N]`: the threads Spark runs tasks on |
| `LAKEHOUSE_READ_ONLY_WAREHOUSES` | `lakehouse_full` | Comma-separated; empty means none. A Spark job that writes, and `make reclaim ARGS=--apply`, refuse these warehouses. |
| `LAKEHOUSE_CLIMATE_SOURCE` | `lakehouse_full` | The warehouse whose RAW `make climate` reads; only read |
| `LAKEHOUSE_CLIMATE_WAREHOUSE` | `lakehouse_climate` | The warehouse `make climate` and `make climate-check` write their tables to |

The `lakehouse` Dagster resource can override `warehouse`, `lock_path` and `max_delete_share` for
one run, through its config. DuckDB in Python spills to `.tmp/` in the repository
(`lakehouse.connect`). The Makefile's own variables are `YEARS`, `WAREHOUSE`, `NAME` and `ARGS`,
and it sets `DAGSTER_HOME`.

## Looking inside the lakehouse

Reads need no lock. Start a Python session with the pipeline's own connection:

```bash
uv run python                                       # the main warehouse
env LAKEHOUSE_WAREHOUSE=lakehouse_full uv run python   # another warehouse
```

```python
from mini_lakehouse.lakehouse import connect
from mini_lakehouse.settings import Settings

con = connect(Settings.from_env())
con.sql("select table_schema, table_name from information_schema.tables where table_catalog = 'lake' order by all")
```

`con.sql(...)` prints as a table in the session. Use `con.sql(...).fetchall()` for values: after a
`con.execute(...).fetchone()`, the next `con.sql` fails with "connection has an unfinished result".

Every query below was run read-only against the main warehouse on 2026-12-03. Pass each block to
`con.sql("...")`: one statement per call.

**Snapshots of a table** (`timestamp_ms` is UTC; `summary` has the counts of each commit):

```sql
select sequence_number, snapshot_id, timestamp_ms, operation
from iceberg_snapshots(lake.raw.ghcn_daily)
order by sequence_number
```

**Snapshot count and latest snapshot of every table:**

```python
for schema, name in con.sql(
    "select table_schema, table_name from information_schema.tables "
    "where table_catalog = 'lake' order by all"
).fetchall():
    print(schema, name, con.sql(
        f"select count(*) as snapshots, arg_max(snapshot_id, sequence_number) as latest "
        f"from iceberg_snapshots(lake.{schema}.{name})"
    ).fetchall())
```

**A table's files.** `content` is 0 for data files and 1 for position-delete files;
`record_count` of a delete file is the rows it deletes.

```sql
select content, count(*) as files, sum(record_count) as records, sum(file_size_in_bytes) as bytes
from iceberg_files(lake.raw.ghcn_daily)
group by content order by content
```

**Files by partition and partition spec.** A `year` partition value counts years since 1970
(54 is 2024).

```sql
select spec_id, partition, content, count(*) as files, sum(record_count) as records,
    sum(file_size_in_bytes) as bytes
from iceberg_files(lake.marts.fct_daily_weather)
group by all order by all
```

```sql
select * from iceberg_partition_specs(lake.marts.fct_daily_weather)
```

**A table as it was** (time travel), by snapshot ID or by time:

```sql
select count(*) from lake.raw.ghcn_daily at (version => <snapshot_id>)
```

```sql
select count(*) from lake.raw.ghcn_daily
at (timestamp => timestamptz '2026-12-02 05:23:00+00')
```

**Rows per layer:**

```sql
select 'raw.ghcn_daily' as table_name, count(*) as rows from lake.raw.ghcn_daily
union all select 'staging.stg_ghcn__observations', count(*) from lake.staging.stg_ghcn__observations
union all select 'marts.fct_daily_weather', count(*) from lake.marts.fct_daily_weather
union all select 'marts.fct_station_month', count(*) from lake.marts.fct_station_month
```

**Live rows in RAW, by year:**

```sql
select year(obs_date) as year, count(*) as rows,
    count(*) filter (where _deleted_at is null) as live
from lake.raw.ghcn_daily
group by 1 order by 1
```

**What the last syncs changed:**

```sql
select _updated_at, count(*) as rows
from lake.raw.ghcn_daily
group by 1 order by 1 desc limit 5
```

**The dbt watermarks:**

```sql
select (select max(_updated_at) from lake.staging.stg_ghcn__observations) as staging_watermark,
    (select max(_updated_at) from lake.marts.fct_daily_weather) as daily_watermark
```

**One station's recent months** (`USW00094728` is New York's Central Park):

```sql
select month_start, avg_tmax_c, avg_tmin_c, total_prcp_mm
from lake.marts.fct_station_month
where station_id = 'USW00094728'
order by month_start desc limit 3
```

Rows a build wrote since a given snapshot: [dbt.md](dbt.md#checking-that-a-build-writes-nothing).

The services and the bucket, read-only:

```bash
docker compose ps
docker compose logs --tail 200 lakekeeper
curl -fsS http://127.0.0.1:8181/management/v1/info        # "bootstrapped", "version"
curl -fsS http://127.0.0.1:8181/management/v1/warehouse   # the warehouses and their profiles
docker compose exec -T seaweedfs du -sb /data             # the store's volume, in bytes
echo "fs.du /buckets/lakehouse/warehouse" | docker compose exec -T seaweedfs weed shell   # one warehouse's folder
echo "fs.ls /buckets/lakehouse" | docker compose exec -T seaweedfs weed shell             # every folder in the bucket
```

## Troubleshooting

| Symptom | Cause | What to do |
|---|---|---|
| ``DriverMismatch: ... Run `make setup`.`` before any dbt run | The DuckDB library for dbt is missing, broken, or not the version of the `duckdb` package | `make setup`. If you changed the `duckdb` pin, change `scripts/setup_driver.py` with it ([development.md](development.md#upgrade-a-pinned-version)). The messages: [dbt.md](dbt.md#the-driver). |
| ``LakehouseUnavailable: Cannot attach warehouse '<name>' at <uri>. Are the services running? Try `make up`. (...)`` | Nothing answers at the catalog URI | `docker compose ps`, then `make up`. Any other attach error, such as an unknown warehouse name, comes as a plain DuckDB error without this hint: check `LAKEHOUSE_WAREHOUSE` and the warehouse list. |
| `<label>: <n> of <m> live rows would be deleted (guard: <share>). Nothing was written.` (`DeleteGuardError`, not retried) | The source lost more than the guard's share of a scope's live rows: a truncated download, or a real mass withdrawal | The failed run records no metadata. Measure the source as it is now and compare it with the `source_files` and `source_bytes` of earlier runs of that asset: in the session of [Looking inside the lakehouse](#looking-inside-the-lakehouse), `from mini_lakehouse.source import GhcnSource`, then `con.sql(GhcnSource("s3://noaa-ghcn-pds").year_files_sql(<year>))`, or `.reference_files_sql("ghcnd-stations.txt")` for a reference file. If the removal is real, sync that scope once with a higher share: the `lakehouse` resource's `max_delete_share` in the run config, or `LAKEHOUSE_MAX_DELETE_SHARE` ([EXERCISES.md](../EXERCISES.md) exercise 2 shows both). The climate job's guard reads the same setting, so set it for one command (`env LAKEHOUSE_MAX_DELETE_SHARE=<share> <command>`), not for the shell. |
| `SourceError`: `year <y>: no source files: ...`, `the source is empty`, `... have a null key`, `duplicate keys in the source ...`, `... fall outside the scope ...`, `cannot read the source: ...`, `key column(s) missing from the source: ...` (not retried) | The source breaks a rule the sync checks before writing; or `GHCN_SOURCE_ROOT` points at the wrong place; or a past year has no files | Nothing was written. For missing years use `make backfill-all`. For a broken file at NOAA, the next republish may fix it: run again then. |
| `TimeoutError: Another writer holds <path>/.lakehouse.lock; gave up after 600s.` | Another writer held the lock for 10 minutes ([who takes it](architecture.md#one-writer-at-a-time)) | `fuser -v .lakehouse.lock` lists the processes that have the file open: the writer and any waiting. Let it finish. Do not delete the lock file while a writer runs: a new file would let a second writer in (reasoning from how `flock` works). In a RAW asset, the retry policy retries this error up to three times ([postponed](postponed.md#smaller-items), M5). |
| ``Run dbt as `uv run python -m mini_lakehouse.dbt_runtime <dbt args>`, not plain dbt: ...`` | `dbt` was run directly | Use the wrapper ([dbt.md](dbt.md#how-dbt-is-run)). |
| The `unique` test on `fct_daily_weather.daily_weather_id` runs out of memory; `fct_station_month` and its tests are skipped | DuckDB has too little memory for the test, or more threads than it can afford | Keep `LAKEHOUSE_THREADS` at its default and `LAKEHOUSE_MEMORY_LIMIT` at its default or higher ([Settings](#settings)), free memory on the host, and build again ([measurements](measurements.md#why-the-dbt-build-ran-out-of-memory-and-the-fix)). |
| A run fails with "blocking asset check failed"; `make load` stops before dbt; the sensor holds back the models that read that table | `live_rows_match_source` or `no_duplicate_live_keys` failed after the sync committed | The rows are written. Read the check's `detail` metadata in the UI: per year, live and source rows, or duplicated keys. Find duplicates with the query below this table. dbt waits until a later run of that asset passes its checks. |
| Reading or writing table files fails with `IO Error: Could not resolve hostname error for HTTP HEAD to 'http://seaweedfs.localhost:8333/...'` (attaching still works: it only talks to port 8181) | The host does not resolve `*.localhost` to loopback | `getent hosts seaweedfs.localhost`; add `127.0.0.1 seaweedfs.localhost` to `/etc/hosts`. The message form was checked with another name that does not resolve. |
| `year <y>: NOAA has no files for it yet; skipped.` (a warning; the run succeeds) | The current UTC year has no files at NOAA yet | Nothing: the next run after NOAA publishes picks it up. |
| A backfill range stops at one year | That year failed (see `SourceError` above); the years before it are committed | Fix the cause and launch the same range again: the committed years write nothing. `make backfill-all` stops at the first failed range. |
| `make backfill-all` prints "Not loading the full history into `lakehouse`, the main warehouse." | The main warehouse is refused by default | Use `WAREHOUSE=<second warehouse>`, or `ARGS=--into-main` if you mean it. |
| `Binder Error: Table "<model>" does not have a column with name "<column>"` in a dbt build | A column was added to an incremental model | `uv run python -m mini_lakehouse.dbt_runtime build --full-refresh --select <model>+` ([dbt.md](dbt.md#adding-a-column-to-a-model)) |
| `make up` fails, or the services are unhealthy | A service did not start | `docker compose ps` and `docker compose logs --tail 200 <service>`. `make down` then `make up` restarts them; the volumes stay. |
| `SparkJobFailed: <job>.py was killed at the container's memory limit of 3g (exit 137). Raise LAKEHOUSE_SPARK_MEMORY, ...` (not retried) | The Spark container reached its memory limit and the kernel killed it | Raise `LAKEHOUSE_SPARK_MEMORY`, or lower `LAKEHOUSE_SPARK_HEAP` or `LAKEHOUSE_SPARK_CORES` ([Settings](#settings)), check the host's free memory, and run again. Killed climate-job reruns, seen on 2026-12-08 at a 1g limit, left no container and both tables at their last snapshot ([measurements](measurements.md#the-memory-limit-lowered-until-the-job-is-killed-2026-12-08)). The rest is reasoning, not seen: Iceberg commits a table's expiry before it deletes the files, so a table whose expiry had committed is correct, and the files not yet deleted are orphans, which a later run removes once they are old enough. The climate job writes each table in one commit, so a run killed during a `MERGE` leaves that table at its last snapshot. |
| `ValueError: Refused: lakehouse is the main warehouse: the one-off options <options> replace its retention settings for this run, ...` from `make maintain` with `--apply` | `--older-than`, `--keep`, `--orphans-older-than` or `--tables` with `--apply`, and `LAKEHOUSE_WAREHOUSE` unset or `lakehouse` | Nothing was started. Check the warehouse: for another one, set `LAKEHOUSE_WAREHOUSE`. On `lakehouse`, add `--allow-main` only when the owner asked for that run ([Snapshot expiry and orphan files](#snapshot-expiry-and-orphan-files)). |
| `Refused: the orphan cutoff <time> is less than 24 hours ago. ...` from `make maintain` | `--orphans-older-than`, or `LAKEHOUSE_ORPHAN_DAYS=0`, gave a cutoff less than 24 hours ago | Nothing was done. Give a cutoff at least a day ago: a file that a write still in progress has not committed yet would look like an orphan. |
| `Refused: <table>: <n> of <m> rows would be deleted (guard: <share>). Nothing was written to it or to a later table. ...` from `make climate` or `make climate-check` (`SparkJobFailed`) | The change set of that table would delete more than `LAKEHOUSE_MAX_DELETE_SHARE` of its rows: most likely a wrong source warehouse (`LAKEHOUSE_CLIMATE_SOURCE`, or for the check `LAKEHOUSE_WAREHOUSE`) or a wrong target (`LAKEHOUSE_CLIMATE_WAREHOUSE`), or a source that lost rows | Nothing was written to that table, nor to a later one; an earlier table of the same run may have been merged. Check both warehouses and the source's rows. If the deletions are real, run again with `ARGS=--allow-mass-delete`, or `allow_mass_delete=True` in `climate()` ([The climate job](#the-climate-job)). |
| `Refused: there is no table source.raw.ghcn_daily to read. ...` from `make climate` or `make climate-check` | The warehouse read as the source (`LAKEHOUSE_CLIMATE_SOURCE`; for the check, `LAKEHOUSE_WAREHOUSE`) has no `raw.ghcn_daily` | Nothing was written. Check the setting, and that the warehouse is loaded. |
| `make climate-check` prints `<n> station-months compared, <n> differ` with a non-zero count, and exits 1 | Spark's months come from RAW as it is now, and dbt's `fct_station_month` from RAW as of the last dbt build. So the check also fails when the marts lag RAW: a sync committed after the last successful dbt build. Otherwise the two engines' rules disagree. | First make sure dbt is up to date: in the Dagster UI, or with the watermark query in [Looking inside the lakehouse](#looking-inside-the-lakehouse), see whether a sync committed after the last successful build. If so, build dbt and run the check again. On `lakehouse` that is a write, for the owner to decide. If it still fails, compare the two tables row by row in DuckDB: attach `lakehouse_climate` next to `lake` with `lakehouse.attach`, and look for the station-months that `climate_check.compare_station_months` counts. |
| `make climate` or `make climate-check` fails with `SparkJobFailed` and an error from the catalog, with no `Refused:` message of the project's own. Expected, not run. | The warehouse it writes to (`LAKEHOUSE_CLIMATE_WAREHOUSE`, default `lakehouse_climate`) does not exist | `make warehouse NAME=lakehouse_climate`, then run again. Nothing should have been written: the job's first statement on that warehouse creates the namespace (reasoning from the job's order). |
| `make climate` fails in the comparison of its result with a table, after a change to the columns in `spark/jobs/weather.py` | The existing tables keep their old columns | Drop them with purge and run again ([The climate job](#the-climate-job)). Reasoning, not run. |
| `UnsupportedFileSystemException: No FileSystem for scheme "s3"` from `remove_orphan_files`, in a Spark job of your own | The procedure's default listing of a table's folder finds no file system for `s3://` in this image | Pass `prefix_listing => true`, as `spark/jobs/maintenance.py` does: the procedure then lists the folder through the table's own file access (Spark spec, section [6.5](superpowers/specs/2026-12-05-spark-second-engine-design.md#65-orphan-files), run in the spike). |
| `The audit's prediction differs from what expiry deleted: <table>: predicted <n>, deleted <n> data and <n> delete files` | Iceberg expired another set of snapshots or files than the audit assumed, for example after a rollback left a history that is not a single line (reasoning: never seen) | The snapshots are expired and the files deleted, and the tables stay readable: Iceberg deletes only files that no kept snapshot references. Keep the message, the record of the run, and look for the cause before the next `--apply`. |

Duplicated live keys in one year of `raw.ghcn_daily`:

```sql
select station_id, obs_date, element, count(*) as live_rows
from lake.raw.ghcn_daily
where _deleted_at is null and year(obs_date) = 2025
group by all
having count(*) > 1
```

Runs that outlast their one-hour storage credentials: two runs of the climate job, about 80
minutes each, had no storage error
([measurements](measurements.md#the-climate-job-over-the-full-history)).
Not covered because never seen: a DuckDB run that outlasts them
([postponed](postponed.md#runs-that-outlast-their-storage-credentials)).

## Storage

**What grows** ([architecture.md](architecture.md#compaction-and-storage-growth)):
every commit adds metadata files; every write adds data or delete files; compaction and full
refreshes leave the files they replace; tables dropped with DuckDB and deleted warehouses leave
all their files until they are reclaimed ([Reclaiming dead folders](#reclaiming-dead-folders));
an integration test session leaves no file, at most the empty directories of a `test_<hex>/`
folder in the bucket ([measurements](measurements.md#a-test-session-leaves-no-file-2026-12-08)).
The files that only old snapshots reference, and orphan files, stay until
`make maintain ARGS=--apply` deletes them ([Snapshot expiry and orphan files](#snapshot-expiry-and-orphan-files)).
Whatever is deleted, the disk space comes back only when SeaweedFS vacuums the volume
([Disk space and the vacuum](#disk-space-and-the-vacuum)).

**Safe to delete** on the host:

| Path | What it is | Effect of deleting it |
|---|---|---|
| `dbt_project/target/`, `dbt_project/logs/` | dbt's compiled project and logs | The next `dg` command, test session or `dbt_runtime parse` writes the manifest again |
| `.drivers/` | The DuckDB library and its manifest | dbt runs stop with `DriverMismatch` until `make setup` downloads it again |
| `.dagster_home/` except `dagster.yaml`, and `.dagster_homes/` | Dagster's instances: run history, partition status, and which schedules and sensors are switched on | All of that is gone; the data in the lakehouse is not |
| The Docker image `mini-lakehouse-spark` | The Spark image | Spark jobs stop with a message that names `make spark-image` until it is built again |

Spark's working files are in the job container's writable layer: on the host's disk, in Docker's
storage, not in the repository. They go with the container.

**`.tmp/` only in part.** It is DuckDB's spill folder (`lakehouse.connect`), and DuckDB's spill
files there are safe to delete while no pipeline process runs. It also holds local working files
that are not: [EXERCISES.md](../EXERCISES.md)'s practice source and Dagster instance
(`.tmp/fixture`, `.tmp/dagster_practice`), the full-history run's Dagster instance
(`.tmp/dagster_home_full`), and logs.

**Not safe to delete:**

- **`.env`.** Lakekeeper stores the warehouse credential encrypted with
  `LAKEKEEPER_PG_ENCRYPTION_KEY`, and the key pair must match SeaweedFS's IAM file and the
  credential registered in the catalog. A new `.env` locks the catalog out of its own data
  (`scripts/setup_env.sh`).
- **The Docker volumes** `mini-lakehouse_pgdata` (the catalog) and `mini-lakehouse_seaweed-data`
  (every file of every warehouse). `make down` keeps them; `docker compose down -v` would delete
  them.
- **`.lakehouse.lock`** while a writer runs (see Troubleshooting).
- **Anything inside a live table's folder in the bucket.** Files that only old snapshots
  reference, and orphan files, are freed through Iceberg:
  [Snapshot expiry and orphan files](#snapshot-expiry-and-orphan-files). The folder of a dropped
  table is freed through the catalog: [Reclaiming dead folders](#reclaiming-dead-folders).
