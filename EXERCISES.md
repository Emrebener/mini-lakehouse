# Exercises

Do these in order; each builds on the previous ones. Every exercise says how to check your work.
Commit any code change after each one, so you can compare and roll back.

Exercises 1 and 7 only read the main warehouse, `lakehouse`. The others write, so they run in a
practice warehouse of their own (exercise 0): the main one then keeps matching
`docs/measurements.md`. Nothing in this stack frees storage, so every write adds to the bucket for
good (README, "Known limitations").

The commands use `env NAME=value command`, which works in bash, zsh and fish.

## 0. A practice warehouse

Create a second warehouse with the integration tests' own helper, and a small source in NOAA's
layout with the tests' fixture: two stations, 2024 and 2025, and trimmed real reference files.

```bash
uv run python -c "from tests.integration.conftest import create_warehouse; create_warehouse('practice')"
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

In the main warehouse, `raw.ghcn_daily` once held two stray loads (1750, and 1763 to 1793) that
were removed with one `DELETE` (`docs/measurements.md`, "What stays loaded"). The rows are gone
from the table, but not from its history. Start `uv run python` without the prefix (this is the
main warehouse), connect as in exercise 0, and list the table's snapshots:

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

`make compact` rewrote `marts.fct_daily_weather` in the main warehouse once, into year partitions
(`docs/measurements.md`, "Files from before a table was partitioned"). List the files each snapshot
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
and replace `s3://lakehouse` with `/buckets/lakehouse`; for the main warehouse that gives
`/buckets/lakehouse/warehouse/<table id>`. In SeaweedFS's shell:

```bash
docker compose exec seaweedfs weed shell
> fs.ls -l /buckets/lakehouse/warehouse/<table id>/data
> fs.du /buckets/lakehouse/warehouse/<table id>
```

- **Check:** the current snapshot references three files of about 140 to 180 MB, one per year.
  The folder also still holds the first build's file, 491,639,730 bytes, which only the first
  snapshot references. The folder holds about twice what the table reads.
- **Think:** is that file garbage? What happens to `at (version => <first snapshot>)` if it goes?
  Repeat this in the practice warehouse after exercise 6 and
  `env LAKEHOUSE_WAREHOUSE=practice make compact` (its folders are under
  `/buckets/lakehouse/practice/`).

## 8. Write the orphan-file cleanup

The first postponed item that needs code (`docs/postponed.md`, "Snapshot expiry and orphan-file
cleanup"). Build it test first, like the rest of the project:

1. Write an integration test in `tests/integration/test_maintenance.py`'s style: a table in the
   test warehouse, two inserts, `compact(con, table, force=True)`, then
   `CALL iceberg_expire_snapshots('<table>', older_than => <now>, retain_last => 1)`. Assert that
   your function returns exactly the files that only the expired snapshots used. Watch it fail.
2. Write `orphan_files(con, table)` in `maintenance.py`. It lists the table's folder with the
   table's own vended credentials (as `vended_probe` in `tests/integration/test_lakehouse.py`
   does), and subtracts every file that a remaining snapshot references (`iceberg_files(...,
   snapshot_from_id => ...)` for each row of `iceberg_snapshots`). Start with the files under
   `data/` and leave metadata files for later.
3. Add a command that prints what it would delete, with sizes, and deletes nothing. Deleting is a
   separate, explicit step that names each file.

- **Check:** in the test, deleting the listed files leaves the current rows and every remaining
  snapshot readable. On the main warehouse, the dry run (it only reads) lists nothing for
  `fct_daily_weather`: its first snapshot still references the 491,639,730-byte file. Do not
  expire snapshots there: that gives up its time travel for good. In the practice warehouse,
  after exercise 7's `make compact`, expire `fct_daily_weather`'s older snapshot: the dry run
  then lists exactly the file the compaction replaced.
- **Think:** a commit in flight has written its files but not yet committed them: how do you keep
  from deleting those (a minimum file age, the writer lock)? Can the table's credentials delete,
  or only write? The dropped tables of the first, failed load (about 1.17 GB) belong to no table
  any more: how would a cleanup find them?

## When you are done

Drop the practice warehouse's tables and then the warehouse itself (Lakekeeper deletes only an
empty warehouse), from the practice session:

```python
from tests.integration.conftest import management, reset_lake, warehouse_id

with writer_lock(settings):
    reset_lake(con)
management(f"/management/v1/warehouse/{warehouse_id('practice')}", "DELETE")
```

Its files stay in the bucket under `/buckets/lakehouse/practice/`. To remove them, run
`fs.rm -r /buckets/lakehouse/practice` in SeaweedFS's shell, as a step of its own, after
checking with `fs.du` what it holds.
