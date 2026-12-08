# Exercises

Do these in order; each builds on the previous ones. Every exercise says how to check your work.
Commit any code change after each one, so you can compare and roll back.

Exercise 1 only reads the main warehouse, `lakehouse`, and exercises 11 and 12 only read its RAW.
Everything else writes, so it runs in a practice warehouse of its own (exercise 0): the main one
then keeps matching `docs/measurements.md`. Writes add to the bucket until Spark's maintenance or
the reclaim frees them ([README, "Known limitations"](README.md#known-limitations)); exercises 8
to 10 use both.

The commands use `env NAME=value command`, which works in bash, zsh and fish.

## 0. A practice warehouse

Create a second warehouse, and a small source in NOAA's layout with the tests' fixture: two
stations, 2024 and 2025, and trimmed real reference files.

```bash
make warehouse NAME=practice
uv run python -c "from pathlib import Path; from tests.support.ghcn_fixture import make_source; make_source(Path('.tmp/fixture'))"
mkdir -p .tmp/dagster_practice && cp .dagster_home/dagster.yaml .tmp/dagster_practice/
```

Every command that writes to the practice warehouse below starts with this prefix. It names the
warehouse, the source and a Dagster instance of its own, so the main instance's history stays
true:

```bash
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice
```

Load it, as `make load` would:

```bash
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets raw/ghcn_daily --partition-range "2024...2025"
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets raw/ghcn_stations,raw/ghcn_countries,raw/ghcn_states,raw/ghcn_elements
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets group:transform
```

To query it, start Python with the warehouse's name and keep the session open:

```bash
env LAKEHOUSE_WAREHOUSE=practice uv run python
```

```python
from mini_lakehouse.lakehouse import connect, writer_lock
from mini_lakehouse.settings import Settings

settings = Settings.from_env()
con = connect(settings)
con.sql("select * from lake.marts.fct_daily_weather order by all")
```

Reads need no lock. Anything that writes from this session goes inside `with writer_lock(settings):`.

- **Check:** `lake.raw.ghcn_daily` has 10 rows and `lake.marts.fct_daily_weather` has 5.
- **Think:** the fixture's 2025 has a station-day with only a TAVG observation. Why is there no
  row for it in `fct_daily_weather`?

## 1. Read a table as it was before a change

In the main warehouse, `raw.ghcn_daily` once held two stray loads (1750, and 1763 to 1793) that were
removed with one `DELETE` (`docs/measurements.md`, "What stays loaded"). The rows are gone from the
table, but not from its history. Do this one before you switch on the schedule
`weekly_spark_maintenance`: once the table has 5 snapshots newer than the one before the `DELETE`
(the `DELETE` and 4 from daily refreshes), the default retention expires it for good. That is
reasoning from the retention settings (7 days, the newest 5 kept), not something seen. Start
`uv run python` without the prefix (this is the main warehouse), connect as in exercise 0, and list
the table's snapshots:

```python
con.sql(
    "select sequence_number, snapshot_id, timestamp_ms, operation from iceberg_snapshots(lake.raw.ghcn_daily) order by 1"
)
```

Find the last snapshot before the `delete`, and count the rows before 2024 in it, then in the table
as it is now:

```python
con.sql(
    "select count(*), count(distinct year(obs_date)) from lake.raw.ghcn_daily at (version => <snapshot_id>) where obs_date < date '2024-01-01'"
)
```

Then do the same by time: `at (timestamp => timestamptz '2026-12-02 05:23:00+00')`, a moment
between the two snapshots. The snapshots' `timestamp_ms` is in UTC; writing the zone keeps the
query from depending on your session's.

- **Check:** the snapshot before the delete holds 384,687 rows from 32 years; the current table
  holds none. The `summary` column of the delete snapshot says how it removed them
  (`added-position-deletes`).
- **Think:** the `DELETE` wrote 32 small files and rewrote nothing. Where are the removed rows'
  bytes now, and what would it take to free them?

## 2. Trip the deletion guard and override it

Truncate the practice source's 2025 to its first row, as a broken download might, and sync:

```bash
uv run python -c "from pathlib import Path; from tests.support.ghcn_fixture import BASE, write_year; write_year(Path('.tmp/fixture'), 2025, BASE[2025][:1])"
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets raw/ghcn_daily --partition 2025
```

Now override the guard for one run, with the `lakehouse` resource's config. (Setting the
environment variable `LAKEHOUSE_MAX_DELETE_SHARE=1` does the same for whatever command it
prefixes.)

```bash
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets raw/ghcn_daily --partition 2025 --config-json '{"resources": {"lakehouse": {"config": {"max_delete_share": 1.0}}}}'
```

Finally restore the source and sync once more, without the override:

```bash
uv run python -c "from pathlib import Path; from tests.support.ghcn_fixture import BASE, write_year; write_year(Path('.tmp/fixture'), 2025, BASE[2025])"
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets raw/ghcn_daily --partition 2025
```

- **Check:** the first run fails with "year 2025: 3 of 4 live rows would be deleted (guard: 5%).
  Nothing was written.", is not retried, and leaves the table's snapshot count unchanged. The
  override marks the three rows deleted: 1 of 4 rows is live. The last sync restores them: 4 of
  4 are live again.
- **Think:** the guard is a share of the live rows in the scope, 5% by default. For a year of
  about 36 million rows, how many rows is that, and how many did NOAA withdraw in the one real day
  measured (`docs/measurements.md`)? When would a count be the better limit?

## 3. Watch one withdrawn source row travel to a mart

In the practice warehouse, withdraw one row from the source: station AE000041196's snowfall on
2025-01-01. The fixture's 2025 has only four rows, so one of them is 25%, and the guard from
exercise 2 would stop the sync: override it again.

```bash
uv run python -c "from pathlib import Path; from tests.support.ghcn_fixture import BASE, write_year; write_year(Path('.tmp/fixture'), 2025, [r for r in BASE[2025] if r[2] != 'SNOW'])"
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets raw/ghcn_daily --partition 2025 --config-json '{"resources": {"lakehouse": {"config": {"max_delete_share": 1.0}}}}'
```

Look at the row in RAW before you build: `_deleted_at` and `_updated_at`. The run's log in the
terminal gives the sync's counts and its snapshot. Then build:

```bash
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets group:transform
```

Follow the row through `stg_ghcn__observations`, `fct_daily_weather` and `fct_station_month`.

- **Check:** RAW keeps the row, with `_deleted_at` set. Staging has it with `is_deleted` true.
  The daily fact keeps that station-day's row, because its precipitation is still valid, with
  `snow_mm` now NULL. The month has `total_snow_mm` NULL and `days_with_snow` 0. `dim_station`
  and `dim_element` gained no snapshot (`iceberg_snapshots`).
- **Think:** what would `fct_daily_weather` do if the precipitation row went too? Compare
  `tests/integration/test_dbt_marts.py::test_marts_follow_changes_and_deletions`, and the real
  case in the README: USW00023271 on 2025-06-01.

## 4. Add a column to a RAW table and read an old snapshot

In the practice session, note the newest snapshot ID of `lake.raw.ghcn_daily`, then:

```python
with writer_lock(settings):
    con.execute("alter table lake.raw.ghcn_daily add column note varchar")
    con.execute("update lake.raw.ghcn_daily set note = 'checked' where element = 'TMAX'")
```

Read the old snapshot with `select * ... at (version => <id>)`. Then change the source again,
sync 2025 with the override from exercise 2, and build. After exercise 3, 2025 has three live
rows, and this change withdraws one of them, more than the guard's 5%:

```bash
uv run python -c "from pathlib import Path; from tests.support.ghcn_fixture import CHANGED_2025, write_year; write_year(Path('.tmp/fixture'), 2025, CHANGED_2025)"
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets raw/ghcn_daily --partition 2025 --config-json '{"resources": {"lakehouse": {"config": {"max_delete_share": 1.0}}}}'
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets group:transform
```

- **Check:** the old snapshot has no `note` column and the current table has it. The sync still
  works. Its new row (ACW00011604, TMIN, 2025-01-03) has `note` NULL, and the TMAX row it
  updated keeps `checked`: the sync sets only the source's columns. The dbt build passes.
- **Think:** the sync's `MERGE` names every column it inserts (`sync.py`). What would a positional
  `INSERT VALUES` do here? Why does no dbt model notice the new column?

## 5. Add an element to `fct_daily_weather`

Do this one on a git branch (`git switch -c tavg`). The dbt models are shared by every warehouse:
once this change is on your main branch, the main warehouse's next `make load` fails the same way
the plain build below does, until its two facts are rebuilt with `--full-refresh` too. Switch
back (`git switch -`) when you are done.

Add the daily average temperature, TAVG, as `tavg_c`: put `'TAVG'` in the list of elements that
count in `dbt_project/models/marts/fct_daily_weather.sql`, add a `max(...) filter (...) / 10.0 as
tavg_c` line like `tmax_c`'s, and give it an `is_between` test (-90 to 60) in `_marts.yml`. First
try a plain build of the model and everything downstream of it:

```bash
env LAKEHOUSE_WAREHOUSE=practice uv run python -m mini_lakehouse.dbt_runtime build --select fct_daily_weather+
```

Then rebuild the same models from scratch:

```bash
env LAKEHOUSE_WAREHOUSE=practice uv run python -m mini_lakehouse.dbt_runtime build --select fct_daily_weather+ --full-refresh
```

Run `uv run python -m mini_lakehouse.dbt_runtime parse` afterwards, so that `dg launch` and the UI
see the new column and test.

- **Check:** the plain build fails with a binder error, "Table "fct_daily_weather" does not have a
  column with name "tavg_c"", and skips everything after it. The full refresh passes, and
  `fct_daily_weather` has `tavg_c` and a new row for AE000041196 on 2025-01-02 with `tavg_c`
  20.0: the station-day that had only TAVG. `iceberg_snapshots` of the table now lists one
  snapshot.
- **Think:** suppose the column had existed and only the list of counted elements changed: why
  would a plain build still not add the old station-day, although its TAVG row was there all
  along? Where did the table's earlier snapshots go? What did the full refresh cost in storage,
  and what will the next `make compact` do to the rebuilt table (`docs/postponed.md`,
  "Partitioning dbt tables from their first build")?

## 6. Backfill a decade and full-refresh

Use real data in the practice warehouse. Empty it first (in the practice session:
`from tests.integration.conftest import reset_lake`, then `reset_lake(con)` under the writer
lock), and from now on leave `GHCN_SOURCE_ROOT` out of the prefix, so NOAA's bucket is the source.

1. Load one year and the four reference tables, and build:

   ```bash
   env LAKEHOUSE_WAREHOUSE=practice DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets raw/ghcn_daily --partition 1909
   env LAKEHOUSE_WAREHOUSE=practice DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets raw/ghcn_stations,raw/ghcn_countries,raw/ghcn_states,raw/ghcn_elements
   env LAKEHOUSE_WAREHOUSE=practice DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets group:transform
   ```

2. Backfill the rest of the decade into RAW, in one run:

   ```bash
   env LAKEHOUSE_WAREHOUSE=practice DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets raw/ghcn_daily --partition-range "1900...1908"
   ```

3. Build with `group:transform` as in step 1, and time it. This merges nine years into STAGING
   and the facts.
4. Rebuild from scratch, the way `make full-refresh` does, and time it:
   `env LAKEHOUSE_WAREHOUSE=practice uv run python -m mini_lakehouse.dbt_runtime build --full-refresh`.

The decade is 66,527,429 rows and 167,503,794 bytes in RAW (counted in the `lakehouse_full`
warehouse). This was not run during the build, so the times are yours to measure.

- **Check:** both builds pass every test and end with the same row counts in the marts. Note both
  times, the largest process (`/usr/bin/time -v`), and what the bucket grew by.
- **Think:** why is merging slower per row than a first build? Why is it safe to rebuild
  STAGING from RAW at any time, but not RAW from NOAA? (Hint: what does NOAA's history keep?)

## 7. Find the files compaction left behind

From here on the exercises use the fixture again, in a fresh practice warehouse. Remove the
practice warehouse as [When you are done](#when-you-are-done) says, then create and load it again
with exercise 0's commands, `GHCN_SOURCE_ROOT` back in the prefix (`make_source` writes the
fixture's 2024 and 2025 afresh), and start a new practice session.

`make compact` rewrote two tables of the main warehouse once, into year partitions, and their
first builds' files stayed in the store (`docs/measurements.md`, "Files from before a table was
partitioned"). The practice warehouse's `stg_ghcn__observations` and `fct_daily_weather` come
from the same first build. Compact them:

```bash
env LAKEHOUSE_WAREHOUSE=practice make compact
```

In the practice session, list the snapshots of `marts.fct_daily_weather` and the files each one
references:

```python
con.sql(
    "select sequence_number, snapshot_id, operation from iceberg_snapshots(lake.marts.fct_daily_weather)"
)
con.sql(
    "select spec_id, file_size_in_bytes, file_path from iceberg_files(lake.marts.fct_daily_weather, snapshot_from_id => <snapshot_id>)"
)
```

Then list the table's folder in the store itself. Take the part of `file_path` before `/data/`
and replace `s3://lakehouse` with `/buckets/lakehouse`; for the practice warehouse that gives
`/buckets/lakehouse/practice/<table id>`. In SeaweedFS's shell:

```bash
docker compose exec seaweedfs weed shell
> fs.ls -l /buckets/lakehouse/practice/<table id>/data
> fs.du /buckets/lakehouse/practice/<table id>/data
```

- **Check:** `make compact` rewrites those two tables, "data files 1 -> 2, ... every file into
  the default partition spec (1 data file of an older partition spec)", and needs no compaction
  in the other two. The fact's newer snapshot, a `replace`, references two files of spec 1, one
  in each year's folder (`obs_date_year=2024`, `obs_date_year=2025`). `data/` still holds the
  first build's file too, of spec 0, which only the first snapshot, the `append`, references.
  `fs.du` of `data/` is the sum of all three files' sizes.
- **Think:** is that file garbage? What happens to `at (version => <first snapshot>)` if it goes?
  In `lakehouse` the same file was 491,639,730 bytes, until an expiry by hand removed it on
  2026-12-06 (`docs/measurements.md`, "The steps on `lakehouse` and the rest of the bucket"):
  what did that expiry give up?

## 8. Predict what snapshot expiry frees

Spark's maintenance expires old snapshots, and Iceberg then deletes the data and delete files
that only those snapshots referenced. Before anything is deleted, the job's audit predicts those
files (`docs/architecture.md`, "Snapshot expiry and orphan files"). Make the prediction yourself
first, in DuckDB, for the largest possible effect: a cutoff of now, and only each table's newest
snapshot kept.

1. Take the time now, in UTC, as your cutoff: `date -u +%FT%TZ`.
2. In the practice session, for each of the 12 tables: which snapshots expire (committed before
   the cutoff, and not the newest), which files each snapshot references (`iceberg_files` as in
   exercise 7), and so which files no remaining snapshot references. Write down your list:
   table, file, bytes.
3. Run the audit from the practice session. It only reads, and takes no lock:

   ```python
   from datetime import datetime
   from mini_lakehouse.spark_runtime import maintain, print_maintenance

   cutoff = datetime.fromisoformat("<cutoff>")
   audit = maintain(settings, older_than=cutoff, keep=1)
   print_maintenance(audit)
   ```

   It prints one line per table and a total, as `make maintain` does. Each table's entry in
   `audit["tables"]` also lists the files themselves, `predicted_paths`.
4. Apply it, with the same cutoff, and list exercise 7's `data/` again. Call it outside any
   `with writer_lock(settings):`, since the runner takes the lock itself:

   ```python
   assert settings.warehouse == "practice"
   print_maintenance(maintain(settings, apply=True, older_than=cutoff, keep=1))
   ```

   Run it from this session, where `settings` names the practice warehouse. On `lakehouse` this
   same run, with its cutoff of now and one snapshot kept, would expire exercise 1's snapshot
   too; there `maintain` refuses it unless it is given `allow_main=True`. The `assert` stops the
   block in any other session, such as exercise 1's, where `settings` names `lakehouse`.

- **Check:** your list and the audit agree: 2 files, the first builds' files of
  `stg_ghcn__observations` and `fct_daily_weather`. The audit's total, "expiry would free 2
  files, <bytes> bytes", is the sum of their sizes. `raw.ghcn_daily` has 2 snapshots and frees
  nothing; the other nine tables have 1. The applied run prints "2 -> 1 snapshots; expiry freed 1
  file" for those two tables, "2 -> 1 snapshots; expiry freed 0 files" for `raw.ghcn_daily`, and
  "0 orphan files removed" on every line. Exercise 7's old file is gone from `data/`, and `fs.du`
  of `data/` fell by exactly its size.
- **Think:** why did `raw.ghcn_daily`'s older snapshot free nothing? In `lakehouse`, expiring
  `raw.ghcn_daily`'s older snapshots would free no data file either (Spark spec, section 6.9):
  what would have to happen first? The job fails if Iceberg deletes another number of files than
  its audit predicted: when could the two differ (`docs/architecture.md`)?

## 9. Choose a retention, and watch a snapshot stop reading

The default retention expires a snapshot once it is 7 days old, but never one of a table's
newest 5 (`LAKEHOUSE_EXPIRE_DAYS`, `LAKEHOUSE_EXPIRE_KEEP`). Apply a rule of your own to one
table. First give `raw.ghcn_daily` two more snapshots: sync exercise 4's changed 2025, then the
original one, each with the override from exercise 2.

```bash
uv run python -c "from pathlib import Path; from tests.support.ghcn_fixture import CHANGED_2025, write_year; write_year(Path('.tmp/fixture'), 2025, CHANGED_2025)"
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets raw/ghcn_daily --partition 2025 --config-json '{"resources": {"lakehouse": {"config": {"max_delete_share": 1.0}}}}'
uv run python -c "from pathlib import Path; from tests.support.ghcn_fixture import BASE, write_year; write_year(Path('.tmp/fixture'), 2025, BASE[2025])"
env LAKEHOUSE_WAREHOUSE=practice GHCN_SOURCE_ROOT=$PWD/.tmp/fixture DAGSTER_HOME=$PWD/.tmp/dagster_practice uv run dg launch --assets raw/ghcn_daily --partition 2025 --config-json '{"resources": {"lakehouse": {"config": {"max_delete_share": 1.0}}}}'
```

List the table's snapshots as in exercise 1, and read each one with `at (version => <id>)`: its
rows, and those with `_deleted_at` null. Then choose a cutoff between the second and the third
snapshot's `timestamp_ms` (UTC), keep 2, and say beforehand which snapshots that expires. Apply
it to this table only, from the practice session, as in exercise 8 (the `assert` stops the block
in any other session):

```python
assert settings.warehouse == "practice"
result = maintain(
    settings,
    apply=True,
    tables=["raw.ghcn_daily"],
    older_than=datetime.fromisoformat("<cutoff>"),
    keep=2,
)
print_maintenance(result)
```

Read the three snapshots again in your open session, and by time as well:
`at (timestamp => timestamptz '<a moment between the first and the second snapshot>+00')`.

- **Check:** before, the three snapshots hold 10, 11 and 11 rows, of which 10, 9 and 10 are
  live. The run prints "raw.ghcn_daily: 3 -> 2 snapshots; expiry freed 0 files, 0 bytes; 0
  orphan files removed". The oldest snapshot then fails with "Could not find snapshot with id
  <id>", and the moment before the second one with "Could not find snapshot at or before
  timestamp ...". The second, older than your cutoff too, still reads 11 rows, 9 live.
- **Think:** which rule kept the second snapshot? Why does the default need both an age and a
  count? Nothing was freed: what would the oldest snapshot have had to hold alone? In
  `lakehouse`, which of `raw.ghcn_daily`'s 36 snapshots would the first weekly run after
  2026-12-09 expire, and could exercise 1 still read the stray loads afterwards?

## 10. Drop a table with DuckDB, and reclaim its folder

DuckDB's `DROP TABLE` asks the catalog for no purge, so a dropped table's folder stays in the
bucket with every file in it, and no table refers to it any more (`docs/operations.md`,
"Reclaiming dead folders"). Make one. In the practice session, copy a table, note the copy's
folder (the part of `file_path` before `/data/`, as in exercise 7), and drop the copy:

```python
assert settings.warehouse == "practice"  # not exercise 1's session, which is on lakehouse
with writer_lock(settings):
    con.execute("create table lake.marts.my_copy as select * from lake.marts.fct_daily_weather")
con.sql("select file_path from iceberg_files(lake.marts.my_copy)")
with writer_lock(settings):
    con.execute("drop table lake.marts.my_copy")
```

Look at the folder in SeaweedFS's shell: `fs.ls` of its `data` and `metadata`, and `fs.du` of the
folder. Then let the reclaim find it, and reclaim it:

```bash
env LAKEHOUSE_WAREHOUSE=practice make reclaim
env LAKEHOUSE_WAREHOUSE=practice make reclaim ARGS=--apply
```

- **Check:** after the drop the folder still holds the data file, a metadata file
  (`00000-<uuid>.gz.metadata.json`) and two Avro files, a manifest and a manifest list. The dry
  run lists that one folder with the bytes `fs.du` gave: "1 folders dead (nothing was changed;
  --apply reclaims them), <bytes> bytes". `--apply` prints "1 folders reclaimed, <bytes> bytes".
  Then `fs.du` of the folder gives 0, `fs.ls -l` shows only the empty `data` and `metadata`, and
  the dry run says "0 folders dead".
- **Think:** the reclaim deletes no file itself: who does, and with which key? Why could it not
  take the copy's vended credentials and delete the folder? What must it find in the folder, and
  why does the catalog refuse to register the metadata of a live table (`docs/operations.md`)?
  Which other commands in this project drop tables with DuckDB?

## 11. Read the climate job's plan, and change its cores and shuffle partitions

The climate job builds monthly figures per station with two groupings in a row: observations
into station-days, station-days into station-months (`docs/architecture.md`, "The climate job").
With `explain=True` it also prints Spark's physical plan of that query, made before the query
runs. Over the full history the job takes about 80 minutes (`docs/measurements.md`, "The climate
job over the full history"), so run it on something smaller: `lakehouse`'s RAW, 104,208,592
rows, which it only reads, into the practice warehouse. Run it from the practice session, where
`settings` names the practice warehouse as the target, and outside any
`with writer_lock(settings):`, since the runner takes the lock itself. The `assert` stops the
block in any other session, where the job would write its tables to that session's warehouse:

```python
assert settings.warehouse == "practice"
import dataclasses
import time
from mini_lakehouse.spark_runtime import climate, print_climate


def run(s=settings, **kw):
    start = time.monotonic()
    print_climate(climate(s, source="lakehouse", target=settings.warehouse, **kw))
    print(f"{time.monotonic() - start:.0f} s")


run(explain=True)
```

The first run creates two tables in the practice warehouse. The reruns do the same work and
write nothing, so time those.

1. In the plan, find the shuffles: the `Exchange` lines. What does each one partition by, and
   into how many partitions? Which filters reached the scan of RAW?
2. Time a rerun with the defaults, 2 cores (`run()`), then with 1 and with 4:
   `run(dataclasses.replace(settings, spark_cores=4))`. Watch the container's memory meanwhile,
   with `docker stats` in another terminal.
3. On a branch (`git switch -c shuffle`), set Spark's `spark.sql.shuffle.partitions` in the jobs'
   session (`build_session` in `spark/jobs/session.py`), to 8 and then to 32, and time a rerun
   with `run(explain=True)` for each. The session need not restart: each run starts a new
   container, which reads `spark/` as it is. Commit there, and switch back (`git switch -`) when
   you are done.

- **Check:** the first run prints "station_month: 1,342,863 rows; 1,342,863 inserted, 0 updated, 0
  deleted; created in snapshot <id>": as many station-months as `lakehouse`'s `fct_station_month`
  holds, while no daily refresh has changed `lakehouse` (`docs/measurements.md`, "The cross-check
  against dbt on real data"). It prints "station_normal: 0 rows" too: `lakehouse` holds no year of
  1991 to 2020. A rerun prints "nothing to write" for both, whatever the settings. The plan has two
  `Exchange hashpartitioning` lines, each into 200 partitions, and into 8 or 32 on your branch: the
  upper one by `station_id` and `_groupingexpression` (the month), the lower one by `station_id` and
  `obs_date`. The plan prints the last step first. The scan, `BatchScan source.raw.ghcn_daily`,
  carries the filters on `_deleted_at`, `q_flag` and `element`. The times and the memory are yours
  to note: they vary from run to run.
- **Think:** both groupings start with the station: could one shuffle by `station_id` serve
  both, and what would that cost? Why does each `Exchange` sit between two `HashAggregate`
  lines? The plan starts with `AdaptiveSparkPlan isFinalPlan=false`: what may Spark still change
  while the job runs, and what does that do to your setting? The `Source:` line counts more rows
  than RAW holds: which ones (exercise 1)? DuckDB built the full history about 15 times as fast,
  year by year (README, "What Spark does here, and what it does not"): where could Spark's time
  go that DuckDB's does not?

## 12. Lower the memory limit until the job is killed

A Spark job's container has a hard memory limit with no swap, `LAKEHOUSE_SPARK_MEMORY` (default
3g). The JVM's heap, `LAKEHOUSE_SPARK_HEAP` (1g), is only a part of what counts against it. In
the practice session, rerun the job with exercise 11's `run`, the limit lowered to 2g and then to
1g. Never raise it above the default on this machine. The `assert` stops the block outside the
practice session, as in exercise 11.

```python
assert settings.warehouse == "practice"
run(dataclasses.replace(settings, spark_memory="2g"))
run(dataclasses.replace(settings, spark_memory="1g"))
```

Before each run, start Docker's event stream in a second terminal, and stop it with Ctrl-C
afterwards:

```bash
docker events --filter event=oom
```

After a run that failed, read the kernel's log of the last minutes:

```bash
journalctl -k --since "15 min ago" | grep -i -e "out of memory" -e oom-kill
```

Then keep the 1g limit and do what the error message suggests, a smaller heap:
`run(dataclasses.replace(settings, spark_memory="1g", spark_heap="512m"))`.

- **Check:** these are the results of the runs made for this text, on this machine
  (`docs/measurements.md`, "The memory limit, lowered until the job is killed"); yours may differ.
  At 2g the rerun prints "nothing to write" for both tables. At 1g it fails early, long before a
  rerun would end, with "mini_lakehouse.spark_runtime.SparkJobFailed: climate.py was killed at
  the container's memory limit of 1g (exit 137). Raise LAKEHOUSE_SPARK_MEMORY, or lower
  LAKEHOUSE_SPARK_HEAP (now 1g) or LAKEHOUSE_SPARK_CORES (now 2)." Docker's stream prints one
  line, `<time> container oom <container id> (...)`, whose labels include
  `name=mini-lakehouse-spark-run-<id>`.
  The kernel's log says "Memory cgroup out of memory: Killed process <pid> (java)", with
  `UID:185`, the image's user `spark`, and names the cgroup `docker-<container id>.scope`.
  `docker ps -a` lists no Spark container afterwards, and `climate.station_month` and
  `climate.station_normal` still have one snapshot each. With the 512m heap the job ran for
  minutes rather than seconds, and was killed at the same limit all the same: the message then
  says "(now 512m)".
- **Think:** exit 137 is 128 + 9, a SIGKILL from the kernel: why does the JVM's own log say
  nothing about it, and how would a heap too small for the job fail instead? In the runs made
  here the smaller heap did not save the job: what else in the container uses memory? Why a hard
  limit with no swap on a desktop rather than letting the job swap (README, "Spark in local mode,
  one container per job")? What would a kill during the `MERGE` leave in the table
  (`docs/operations.md`, "Troubleshooting")?

## 13. Add a table of anomalies to the climate job

Add a third table to the climate job, test first: `climate.station_month_anomaly`, one row for
each row of `station_month` whose station has a normal for that calendar month in
`station_normal`. Its columns are `station_id`, `month_start`, and the month's difference from
the normal: `tmax_anomaly_c` (`avg_tmax_c` less `normal_tmax_c`), `tmin_anomaly_c` and
`prcp_anomaly_mm`, NULL where either side is NULL. Compute it from the two tables as the job has
just written them, partition it like `station_month`, and write it as the job writes those, so
that a rerun writes only what changed. `--months-only`, which `make climate-check` uses, leaves
it out, as it leaves out the normals. Work on a branch.

1. An in-image unit test, in `spark/tests/test_weather.py`, of a pure function in
   `spark/jobs/weather.py`, on a few rows built in the test, as
   `test_normals_average_each_calendar_month_over_the_period` does. Watch it fail with
   `make test-spark`, then write the function.
2. An integration test in `tests/integration/test_spark_climate.py`, with the module's `built`
   fixture (the fixture's RAW and dbt's models; normals over 2024 to 2025): the first run, then
   the changed year, as `test_a_changed_year_is_followed_row_by_row` does, then a rerun with
   nothing changed. Put it after the tests that use `first_run`: they share one first run, and
   `built` empties the warehouse (the module's docstring). Watch it fail, then add the table to
   `spark/jobs/climate.py`.
3. Run `make test-spark`, `make lint` and the module:
   `uv run pytest -m integration tests/integration/test_spark_climate.py`. Say what the table
   holds in `docs/architecture.md` ("The climate job"), in the same commit.

- **Check:** on the first run the result's `tables` has a third entry, `station_month_anomaly`, with
  `created` true, 4 rows and 4 inserted, which `make climate` would print as "station_month_anomaly:
  4 rows; 4 inserted, 0 updated, 0 deleted; created in snapshot <id>". Station A's (`ACW00011604`)
  January 2024 and January 2025 have `tmax_anomaly_c` -0.5 and 0.5. After `CHANGED_2025` is synced,
  the job reports 0 inserted, 2 updated and 1 deleted for it, 3 rows: A's two Januaries become -0.75
  and 0.75, and B's (`AE000041196`) January 2025 is gone. The rerun with nothing changed writes no
  snapshot in any of the three tables. The module's other tests pass unchanged.
- **Think:** why compute it from the two tables rather than from RAW again? One observation of
  1995 corrected: which rows of the three tables change, and which data files does the
  copy-on-write `MERGE` then rewrite? dbt would need tombstones for this table: why does Spark
  not?

## When you are done

Remove the practice warehouse through the catalog, so that it leaves no file in the bucket. From
the practice session, with nothing else running against the warehouse: drop every table with
purge, so the catalog deletes its files; reclaim the folders of the tables that were dropped with
DuckDB (exercise 6's `reset_lake` and exercise 10 drop some); then delete the warehouse, which
Lakekeeper does only once it is empty.

```python
from mini_lakehouse.catalog import delete_warehouse
from mini_lakehouse.reclaim import purge_tables, reclaim

with writer_lock(settings):
    purge_tables(settings)
reclaim(settings, apply=True)  # takes the writer lock itself
delete_warehouse("practice")
```

`purge_tables` returns how many tables it dropped, and `reclaim` the folders it emptied. In
SeaweedFS's shell, `fs.du /buckets/lakehouse/practice` then gives 0: only empty directories are
left. `make reclaim ARGS=--list-deleted` lists nothing of it. The practice source and Dagster
instance, `.tmp/fixture` and `.tmp/dagster_practice`, stay on the host until you delete them.
