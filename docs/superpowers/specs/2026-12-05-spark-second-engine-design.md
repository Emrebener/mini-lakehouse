# Spark as a Second Engine: Design Spec

- **Date:** 2026-12-05
- **Status:** Approved by Emre on 2026-12-05; built on 2026-12-06, on the branch
  `spark-second-engine`. The exercises (section 17) and the steps on `lakehouse` (section 15)
  wait for him. Section 19 lists what changed during the build.
- **Repo:** `~/Projeler/mini-lakehouse`
- **Related:** [the first version's spec](2026-11-30-mini-lakehouse-design.md);
  [postponed work](../../postponed.md); [measurements](../../measurements.md). The throwaway
  spike of 2026-12-05 is not part of the repo; section 6 is its record.

## 1. Purpose

Add Apache Spark as a second engine on the same Iceberg tables, through the same Lakekeeper
catalog. Two reasons, in Emre's words, shape every choice:

1. **The project has a stated weakness that Spark may fix.** The README says "storage only
   grows". Spark becomes the engine that does table maintenance, so it is here for a real reason.
2. **Spark and PySpark go on the CV truthfully.** The PySpark code must be something its owner
   can read and defend in an interview, and the README must say what Spark does here and what it
   does not.

Spark does two things:

- **Maintenance:** it expires old snapshots and removes orphan files, and reports beforehand what
  that will free.
- **One batch job over the full history that dbt does not build:** monthly figures per station
  from 1750 on, and each station's 1991 to 2020 climate normals.

The spike also found that the catalog itself can delete a dropped table's files. So a third,
smaller part needs no Spark: reclaiming the folders that dropped tables and deleted warehouses
left behind, and a test teardown that leaves nothing.

### Success criteria

1. Storage shrinks after maintenance. It is measured before and after as logical bytes (the
   filer) and as disk bytes (the SeaweedFS volume), on a practice warehouse holding 2024 to 2026,
   and recorded in `docs/measurements.md`.
2. The maintenance job's prediction of the files it will delete equals the files that are gone
   afterwards, in a test.
3. After Spark has touched the tables, DuckDB reads every table with the same rows, a kept
   snapshot still reads by ID, and a second sync and dbt build with nothing changed write no
   snapshot. Tests show each.
4. The batch job builds `station_month` over the full history and `station_normal` for 1991 to
   2020 into the warehouse `lakehouse_climate`. A rerun with unchanged input writes no snapshot.
5. For 2024 to 2026, Spark's `station_month` equals dbt's `fct_station_month`: in a test on the
   fixture, and once on real data, with the result recorded.
6. No Spark process holds a storage key, and no Spark job that writes runs alongside the sync or
   dbt. Tests show both.
7. The Spark tests run in a throwaway warehouse on the fixture, never read NOAA, and fit in CI's
   20-minute job. The measured time is recorded.
8. A session of integration tests leaves no files in the bucket.
9. The README's "Known limitations", `docs/postponed.md`, `docs/architecture.md` and
   `docs/operations.md` describe the new state, including what Spark did not solve. The README
   says what Spark does here and what it does not.
10. `EXERCISES.md` has a rewritten exercise 8 and a few new exercises that make the owner run and
    change the Spark jobs.

## 2. Goals, non-goals and anti-goals

**Goals:** the success criteria above, with every number in the docs taken from a run recorded
in `docs/measurements.md`.

**Non-goals:**

- STAGING and MARTS over the full history. The dbt marts are not rebuilt in PySpark (Emre,
  2026-12-05).
- Spark doing compaction. DuckDB keeps it; what the spike learned goes to `docs/postponed.md`.
- Spark replacing DuckDB anywhere in the sync or in dbt.
- A Spark cluster, Spark Connect, structured streaming, or Spark as an always-on service.
- A Dagster asset for the batch job (section 11).
- Automatic vacuuming of SeaweedFS's volumes.

**Anti-goals.** A proposal, as in the first spec. These would make the work a failure even if it
runs:

- PySpark code its owner cannot explain line by line: clever abstractions, or logic hidden in
  the runner.
- A storage key in a Spark setting, an image, or a Compose environment.
- A Spark job that can run outside the writer lock, or without a memory limit.
- A claim about Spark that the project cannot back: cluster operation, tuning at a scale it
  never ran, or "Spark is faster" without the measurement.
- Deleting anything in `lakehouse` or the rest of the bucket without the owner's explicit word
  (section 15).

## 3. Constraints

- **Every hard rule in `CLAUDE.md` still applies.** Three matter most:
  - **Rule 9.** Never write to `lakehouse_full`. Write to `lakehouse` only when the owner asks.
    The batch job reads `lakehouse_full` and writes to a third warehouse.
  - **Rule 4.** One writer at a time. The writer lock is not reentrant.
  - **Rule 12.** Every number in the docs comes from `docs/measurements.md`. The spike's numbers
    stay in section 6 of this spec, as the first spec's did.
- **Rule 10, for Spark too:** it attaches with no storage settings and gets vended, per-table
  credentials.
- **Rule 13:** every flag, config key and procedure name is checked against the docs or the
  source of the pinned version before use. Section 6 says which were run and which only read.
- **No Java on the host.** Spark runs in a container.
- **Memory is tight:** 14.9 GiB of RAM with a desktop session and about 30 other containers. At
  the start of the spike 2.1 GiB was available and 10.9 GB of swap was in use. Spark gets a hard
  memory limit. DuckDB is held to 3 GB for the same reason.
- **Tests** never read NOAA and never write to `lakehouse` (rule 8).
- **No container runs privileged.**
- **Linux x86-64 only,** as before.

## 4. Approaches considered

### 4.1 How Spark runs and how the pipeline drives it

| | Approach | For | Against |
|---|---|---|---|
| **A** | **A job container per run, started by a host wrapper.** The wrapper takes the writer lock and runs `spark-submit` on a PySpark script in a memory-limited Compose container, as `dbt_runtime` runs dbt. | The only one the spike ran end to end. A hard limit: it killed a runaway job, not the desktop. Submitting a job script to a container is how Spark jobs are usually shipped. | About 30 s of overhead per run. Two test runners: pytest on the host and pytest in the image. An image of our own. |
| B | PySpark in the `uv` environment, with a pinned JDK downloaded into `.drivers/`. Jobs run in-process. | The simplest code and one test runner. | A 456 MB package and a JDK on the host. No hard memory limit: in the spike a 1 GiB heap grew to 1.46 GB. Nothing of it was run. |
| C | A Spark Connect server in a limited container, with the thin `pyspark-client` on the host. | One test runner, a hard limit, a current Spark feature. | An unauthenticated port that runs code; a server idling at about 0.7 GB; no JVM access, which the orphan test needs (section 6.5); one server for several warehouses was not run. It would need a second spike. |

**Chosen: A** (Emre).

### 4.2 Where the batch job's output goes

| Option | For | Against |
|---|---|---|
| **A third warehouse, `lakehouse_climate`** | `lakehouse` stays as `docs/measurements.md` describes it, `lakehouse_full` stays read-only, and the warehouse can be dropped with purge. | Spark reads one catalog and writes another: not run in the spike (section 14). |
| A namespace in `lakehouse` | Every consumer-facing table in one place. | Writes to `lakehouse`; the README's table counts and its "second run writes nothing" claim would have to cover it. |
| `lakehouse_full` | Next to its input. | Rule 9 forbids it. |

**Chosen: `lakehouse_climate`** (Emre).

### 4.3 Where "storage shrinks" is measured

| Option | For | Against |
|---|---|---|
| On `lakehouse` only | Real numbers on the real warehouse. | Irreversible: it gives up time travel, and it would be the first run of new code. |
| On a practice warehouse only | `lakehouse` is untouched. | `lakehouse` would keep growing; the README would have to say it was never maintained. |
| **Practice first, then `lakehouse` on the owner's word** | The first real run is on a copy. The steps on `lakehouse` are explicit and separate. | Two measurements to record. |

**Chosen: practice first, then two gated steps on `lakehouse`** (Emre; section 15).

## 5. Decisions

"Emre" means decided or confirmed by him on 2026-12-05. "Design" means a call made while
writing this spec. Those marked "shown" were put to him as proposals he could correct and he did
not object; check them while reading.

| Decision | Choice | Why | By |
|---|---|---|---|
| What Spark is for | Maintenance, and one batch job over the full history that dbt does not build | The two reasons in section 1 | Emre |
| The dbt marts in PySpark | Not built | Two implementations of every model would have to stay in step | Emre |
| How Spark runs | Approach A | Section 4.1 | Emre |
| Output warehouse | `lakehouse_climate` | Section 4.2 | Emre |
| What "shrinks" means | Both logical bytes and disk bytes are recorded. The vacuum that frees disk space is a step the owner runs himself. | SeaweedFS frees disk only when it vacuums a volume, and the volume files also hold `lakehouse_full` (section 6.7) | Emre |
| Where it is measured | A practice warehouse with 2024 to 2026 from NOAA, dropped with purge afterwards | Section 4.3 | Emre |
| Retention | Keep 7 days of snapshots and never fewer than 5 per table. Remove orphan files once they are 3 days old. All three are settings. | Time travel is a feature the README shows; 3 days is Iceberg's default for orphans | Emre |
| `lakehouse` itself | The plan ends with two steps, each waiting for his explicit go: a one-off expiry of the pre-compaction snapshot of `fct_daily_weather` and `stg_ghcn__observations` (keep 1, those two tables only), and the reclaim of the dead folders | Rule 9. The default retention frees nothing there today (section 6.9). | Emre |
| The weekly schedule | Switching it on in the UI is his go for maintenance on `lakehouse` under the retention settings. No further guard. | As for `daily_refresh` and `weekly_compaction`: off until he switches it on | Emre |
| Versions | Spark 4.1.4 and Iceberg 1.12.0, the image `apache/spark:4.1.4-scala2.13-java21-python3-ubuntu` | The newest pair that exists: Spark 4.3.0 has no Iceberg runtime (section 6.1) | Design |
| Compaction | Stays with DuckDB; Spark cleans up after it | The compaction code, its tests and its docs are a showcased part; expiry already frees what a rewrite replaces | Design (shown) |
| Reclaim and test teardown | Plain Python against the catalog, no Spark | The catalog does the deleting (section 6.6) | Design (shown) |
| The batch job's tables | `station_month` (full history) and `station_normal` (1991 to 2020), merged so that an unchanged rerun writes nothing, cross-checked against `fct_station_month` | Section 9 | Design (shown) |
| The image | Our own, built from the official one, with the two Iceberg jars checked against pinned SHA-256 values, and pytest | No download at run time; the pins are in one file, as in `scripts/setup_driver.py` | Design |
| Spark's working files | Inside the container, removed with it. Nothing of Spark's is mounted from `/tmp`. | The spike's spill folder was on RAM-backed `/tmp` and counted as the container's memory (section 6.8); files written by the container's user cannot be deleted by the host user | Design |
| Deleting is opt-in | `make maintain` and `make reclaim` only report; `ARGS=--apply` deletes | Both are irreversible | Design |
| A read-only list | Every Spark job that writes, and the reclaim, refuse the warehouses named in a setting that defaults to `lakehouse_full` | Rule 9, enforced in code | Design |
| Orphans newer than 24 hours | Refused, unless a flag that only tests and the practice measurement pass | Iceberg's procedure refuses them for safety; its error names the only other route (section 6.5) | Design |
| Which jobs take the lock | Every Spark job that writes, whatever the warehouse; the reclaim when it applies | One rule, as for every other writer | Design |
| Scheduling | Maintenance is a Dagster job with a weekly schedule, after compaction. The batch job runs on demand with a Make target. | `lakehouse_full` is not refreshed daily, and its runs live in another Dagster instance | Design |
| Limiting a run to some tables | The maintenance job takes a list of tables for one run | The one-off step on `lakehouse` needs it | Design |
| Real-data cross-check | The monthly logic runs once over `lakehouse`'s own RAW (read only), into a scratch namespace of `lakehouse_climate`, and is compared with `lakehouse`'s `fct_station_month` | The two warehouses' RAW can differ by a day of NOAA's corrections; the same input makes the comparison exact | Design |
| Anomalies | Not built: an exercise | The owner asked for exercises that change the Spark jobs | Design |

## 6. Verified facts

From the spike on 2026-12-05, on this machine. "Run" means tested in a throwaway warehouse
(`spike_<8 hex>`, created with `create_warehouse` from `tests/integration/conftest.py`) loaded
with the tests' fixture by the sync and dbt. "Read" means taken from documentation or source at
the pinned version and not tested. Both spike warehouses were removed and left no bytes;
`lakehouse` was only read, and `lakehouse_full` was only read and still measured 10,005,962,245
bytes afterwards. The sizes below are a fixture's, in kilobytes: they show what happens, not how
much.

### 6.1 Versions

| Fact | How |
|---|---|
| Iceberg's newest release is 1.12.0. Maven Central has `iceberg-spark-runtime` for Spark 3.5 (Scala 2.12 and 2.13), 4.0 and 4.1 (Scala 2.13), and no later Spark. | Read (Maven Central's listing) |
| Spark's newest image is 4.3.0; the newest 4.1 is 4.1.4, of 2026-10-28. | Read (Docker Hub's tags) |
| The image `apache/spark:4.1.4-scala2.13-java21-python3-ubuntu` took 43 s to pull and is 2,183,869,270 bytes. It runs as the user `spark` (uid 185), with Java 21.0.12. | Run |
| The two jars: `iceberg-spark-runtime-4.1_2.13-1.12.0.jar`, 48,309,426 bytes, and `iceberg-aws-bundle-1.12.0.jar`, 69,034,612 bytes. Maven Central publishes a `.sha256` file for each. | Run (downloaded); read (the checksum files exist) |
| `pyspark` 4.1.4 on PyPI is a 456 MB source package. `pyspark-client` 4.1.4 is 2 MB and resolves against this project's pins. | Read (PyPI); run (`uv pip install --dry-run`) |

### 6.2 The catalog and credentials

The session settings that worked, with no other catalog or storage setting:

```
spark.sql.extensions                                       org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.lake                                     org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lake.catalog-impl                        org.apache.iceberg.rest.RESTCatalog
spark.sql.catalog.lake.uri                                 http://lakekeeper:8181/catalog
spark.sql.catalog.lake.warehouse                           <warehouse name>
spark.sql.catalog.lake.header.X-Iceberg-Access-Delegation  vended-credentials
spark.sql.session.timeZone                                 UTC
```

- **Run:** with these, in a container on the Compose network `mini-lakehouse_default`, Spark
  read every table. Inside that network `seaweedfs.localhost` resolved through the service's
  alias. No key was given to Spark.
- **Run:** the catalog's table response carries, in `storage-credentials`, the session
  credentials, `s3.session-token-expires-at-ms`, and `client.refresh-credentials-endpoint`
  (the table's `/credentials` endpoint, which the catalog's `/v1/config` also lists).
- **Run:** a procedure called with `table => 'raw.ghcn_daily'` logs a warning with a stack trace
  ("Failed to load catalog: raw") before it works. With `table => 'lake.raw.ghcn_daily'` it does
  not.
- **Run:** `spark.sql.catalog.lake.rest-metrics-reporting-enabled=false` is accepted; the reads
  of `lakehouse_full` used it.
- **Run:** SeaweedFS refuses a token lifetime under 900 seconds. A warehouse's storage profile
  takes `sts-token-validity-seconds`; 900 gave tokens of 900 s.

### 6.3 Reading and writing across the two engines

All on format version 2.

| Check | Result |
|---|---|
| Spark reads the 12 fixture tables, after a changed year and a second dbt build, so with position-delete files in four tables | Same rows as DuckDB in every table. Compared as a hash of all rows, with timestamps in UTC and doubles rounded to 6 places. |
| DuckDB reads after Spark's `expire_snapshots` and orphan removal | Same rows in all 12 tables |
| Snapshots after expiry with `retain_last => 1` | The kept one reads by ID in DuckDB; an expired one fails with "Could not find snapshot with id" |
| An unchanged sync (two years, four reference tables) and dbt build after Spark's maintenance | No new snapshot in any table |
| Spark's `rewrite_data_files` on `fct_daily_weather` (`where` on 2025, `delete-file-threshold` 1) and `fct_station_month` (`delete-file-threshold` 1, `remove-dangling-deletes`) | Rewrote 3 files to 2 and 2 to 1. DuckDB read the same rows; an unchanged sync and build wrote no snapshot. |
| A real change afterwards (2025 republished: 3 updated, 1 deleted in RAW), then dbt build with its tests | Passed; the 2025 rows of both facts are the ones `test_first_build` expects; no tombstone left |
| A table Spark created through the DataFrame API, partitioned by year, then a copy-on-write `DELETE`, and a merge-on-read `DELETE` and `UPDATE` | DuckDB read the same 50 rows. The table is format version 2, with 3 position-delete files. |
| Spark's merge-on-read `DELETE` and `UPDATE` on a DuckDB-made table that already had DuckDB's delete files | DuckDB read the same 32 rows |
| DuckDB's `INSERT`, `UPDATE` and `DELETE` on the Spark-made table | Spark read the same 47 rows |

### 6.4 Expiry

- **Run:** `CALL lake.system.expire_snapshots(table => ..., older_than => TIMESTAMP '<now>',
  retain_last => 1)` deleted files in SeaweedFS with the table's vended credentials. The spike
  warehouse went from 263,618 to 222,318 bytes in the filer and from 128 to 112 files: 6 Parquet
  files and 13 Avro files gone, 3 metadata files added.
- **Read:** the arguments `table`, `older_than` (default 5 days ago), `retain_last` (default 1,
  kept regardless of `older_than`), `max_concurrent_deletes`, `stream_results`, `snapshot_ids`,
  `clean_expired_metadata`, and the six `deleted_*_count` outputs (Iceberg 1.12.0's
  `spark-procedures.md`).
- **Read:** Lakekeeper writes no metadata file for a commit that changes nothing, and deletes
  the oldest tracked metadata file once a table has more than 100 previous ones
  (`write.metadata.previous-versions-max`; Lakekeeper 0.15.1's `table-maintenance.md`). Its own
  expiry, orphan removal and compaction are in the paid edition.

### 6.5 Orphan files

- **Run:** the procedure's default listing fails:
  `UnsupportedFileSystemException: No FileSystem for scheme "s3"`. With
  `prefix_listing => true` it lists through the table's own file access and works.
- **Run:** the procedure refuses a cutoff newer than 24 hours, also as a dry run: "Cannot remove
  orphan files with an interval less than 24 hours ... you can use the Action API".
- **Run:** Iceberg's action, called through PySpark's JVM gateway with a cutoff of now and prefix
  listing, removed exactly the 11 files that were orphans: the 10 that DuckDB's own
  `iceberg_expire_snapshots` had cut loose in one table (4 Parquet, 6 Avro) and one stray file
  written into another table's folder and never committed. The warehouse went to 192,743 bytes.

  ```python
  table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, "lake.ns.t")
  result = (
      spark._jvm.org.apache.iceberg.spark.actions.SparkActions.get(spark._jsparkSession)
      .deleteOrphanFiles(table).olderThan(cutoff_ms).usePrefixListing(True).execute()
  )
  list(result.orphanFileLocations())
  ```

- **Read:** the procedure skips its 24-hour check when `spark.testing` is `true`
  (`RemoveOrphanFilesProcedure.java`). Not used: that switch is Spark's own and changes more
  than this.
- **Read:** `file_list_view` makes the procedure compare against a table of `file_path` and
  `last_modified` instead of listing.

### 6.6 Dropped tables and the catalog's purge

- **Run:** Lakekeeper 0.15.1 deletes a dropped table's whole folder when the drop request asks
  for a purge or carries no purge flag: the folder was empty within 10 s. In another run a
  stray, uncommitted file in the folder was gone too. Its log says "Task of `tabular_purge`
  worker exited successfully. Data at location ... deleted."
- **Run:** with `purgeRequested=false` the folder stays. DuckDB 2.0.1's `DROP TABLE` sends that:
  the catalog's audit log records `"purge":false` for the user agent `duckdb/v2.0.1`.
- **Run:** Spark's plain `DROP TABLE` and its `DROP TABLE ... PURGE` (with the catalog option
  `rest-catalog-purge=true`) both left an empty folder.
- **Run:** a dropped table's leftover folder can be reclaimed with no storage key: register its
  newest `*.metadata.json` as a table (`POST /catalog/v1/{prefix}/namespaces/{ns}/register`,
  body `name` and `metadata-location`), then drop it with `?purgeRequested=true`. A folder of
  106,285 bytes was empty 5 s later.
- **Run:** a deleted warehouse's folder can be reclaimed the same way. After every table was
  dropped by DuckDB and the warehouse deleted, its folder held 520,839 bytes. A new warehouse of
  the same name has the same key prefix; registering and purging the 14 leftover table folders
  emptied it, and the warehouse was deleted again.
- **Run:** dropping every table with purge and then deleting the warehouse left 0 bytes.
- **Run (read only):** the main warehouse's prefix holds 23 folders: 12 used by tables
  (2,073,200,794 bytes) and 11 used by no table (1,165,213,657 bytes, the figure in
  `docs/measurements.md`). Each of the 11 has a metadata file.

### 6.7 SeaweedFS and disk space

- **Run (read only):** SeaweedFS keeps objects in volume files of at most 1024 MB. A delete
  raises a volume's `DeletedByteCount`; the file keeps its size.
- **Read:** `volume.vacuum [-garbageThreshold=0.3] [-collection=...] [-volumeId=...]` in
  `weed shell` "compact[s] volumes if deleted entries are more than the limit"; the master's
  default threshold is 0.3 (`weed master -h`).
- **Run (read only):** this `weed mini` logs "Vacuum plugin worker connected, disabling master
  automatic vacuum". Whether that worker vacuums on its own is not known.
- **Not run:** a vacuum.

### 6.8 Credentials that expire, running cost, and the batch job

- **Run:** with 900-second tokens, a table object and a DataFrame were held for 960 s. With
  Iceberg's default settings, the DataFrame scan, a read and a delete through the old table
  object, an expiry and an insert all worked. With
  `spark.sql.catalog.lake.client.refresh-credentials-enabled=false`, the read and the delete
  through the old table object got 403 from SeaweedFS. So the store enforces expiry and Iceberg
  refreshes. The wait was idle: a task running across the boundary was not tested.
- **Run:** a session was up 6 s after the script started. The small maintenance runs took 21 to
  34 s inside the script and about 42 s as a `docker run`, the first one including the jar
  download.
- **Run (read only, `lakehouse_full`):** monthly averages per station and their 30-year means,
  for TMAX, TMIN and PRCP of 1991 to 2020: 627,198,661 observations gave 976,854 station-month
  normals in 180 s and 208 s (two runs), with `local[2]` and a 1 GiB heap. One year (1995,
  20,880,128 observations) took 15 s.
- **No valid memory figure.** The spike's spill folder was on `/tmp`, which is RAM-backed on
  this machine, so the spill counted as the container's memory. A run limited to 2 GiB was
  killed by the kernel (exit 137) with the JVM at 1.46 GB; the same run limited to 3 GiB
  finished. A killed run leaves its spill files behind, owned by uid 185.

### 6.9 What expiry would free in `lakehouse` today

Run on 2026-12-05, read only, with DuckDB (`iceberg_snapshots`, and `iceberg_files` for each
snapshot):

| Retention | Bytes that only expired snapshots reference |
|---|---|
| The newest 5 of each table (the default) | 0 |
| The newest 1 of each table | 839,567,050 |

- `fct_daily_weather` and `stg_ghcn__observations` have 2 snapshots each. Their first builds'
  files, 491,639,730 and 347,927,320 bytes, are referenced only by the older one.
- `raw.ghcn_daily` has 36 snapshots, and its current snapshot references every data file: the
  `DELETE` of the stray loads rewrote nothing.
- The other nine tables have 1 snapshot each. Every snapshot is from 2026-12-02.
- **Read:** `expire_snapshots` also takes `snapshot_ids`, an array of snapshots to expire.

### 6.10 Not verified

Each of these is settled in the task that needs it; section 14 gives the fallbacks.

- Two REST catalogs in one Spark session.
- Reading a metadata table as of a snapshot, which the audit needs.
- A `MERGE` that deletes, for the batch job.
- pytest inside the image.
- How long the catalog's purge takes for a folder of hundreds of megabytes.
- That the catalog refuses to register the metadata of a live table.
- The Spark tests' time on a GitHub runner.
- What a vacuum frees.

## 7. Architecture

```
┌──────────────────────────────────────────────────────────────┐
│ Host: uv, Python 3.13                                        │
│                                                              │
│   Dagster ─▶ sync (DuckDB) ─▶ RAW                            │
│          ├─▶ dbt (DuckDB)  ─▶ STAGING, MARTS                 │
│          └─▶ spark_runtime ──┐   make maintain / make climate│
│   reclaim (Python) ──────────┼──────────────┐                │
│   every writer holds .lakehouse.lock        │                │
└──────────────────────────────┼──────────────┼────────────────┘
          docker compose run   │              │ REST: register, drop with purge
┌──────────────────────────────▼───────┐   ┌──▼────────────────────────────┐
│ spark (one container per job)        │   │ Lakekeeper 0.15.1             │
│ Spark 4.1.4, Iceberg 1.12.0          ├──▶│ vends table credentials;      │
│ local mode, hard memory limit        │   │ purges dropped tables' files  │
│ no storage key                       │   └──┬────────────────────────────┘
└──────────────────────────────┬───────┘      │
        S3, vended credentials │              │ its own key
                         ┌─────▼──────────────▼─────┐
                         │ SeaweedFS 4.36           │
                         └──────────────────────────┘
```

### 7.1 The image

`spark/Dockerfile` builds `mini-lakehouse-spark` from the official image pinned in section 5:

- the two Iceberg jars, downloaded from Maven Central and checked against SHA-256 values pinned
  in the Dockerfile, in Spark's own jar folder, so no job downloads anything;
- pytest, for the in-image unit tests;
- the user stays `spark`; nothing runs as root at run time.

The Spark version, the Iceberg version and the two checksums change together. That becomes a
hard rule in `CLAUDE.md`, next to "one DuckDB version".

### 7.2 The Compose service

A service `spark` in `compose.yaml`:

- it is behind a Compose profile, so neither `make up` nor a plain `docker compose up` starts
  it; it only ever runs through `docker compose run --rm`;
- it has a memory limit and no swap beyond it (the spike's `--memory` and `--memory-swap`);
- it is on the default network, where `lakekeeper` and `seaweedfs.localhost` resolve;
- it mounts the job scripts read-only, and nothing else of the repository;
- it gets no variable from `.env`: no `SEAWEED_*`, no `POSTGRES_PASSWORD`;
- it publishes no port, unless the Spark UI is wanted (section 14).

### 7.3 The runner

`src/mini_lakehouse/spark_runtime.py` is to Spark what `dbt_runtime.py` is to dbt. Its one
entry point runs a named job:

1. It refuses a job that writes when the target warehouse is on the read-only list.
2. It takes `writer_lock(settings)` if the job writes. Like `run_dbt`, it must never be called
   by a process that already holds the lock.
3. It runs `docker compose run --rm spark spark-submit` with `local[N]`, the driver's heap, the
   settings of section 6.2 built from `Settings` (the warehouse comes from `LAKEHOUSE_WAREHOUSE`,
   as everywhere), and a marker variable.
4. Each job refuses to start without that marker, as `catalogs.yml` refuses plain `dbt`. So a
   job cannot be started around the lock by accident.
5. The job prints its result as one JSON line at the end; the runner parses it and returns it,
   for Dagster's metadata, the Make targets and the tests.
6. An exit status of 137 is reported as "killed at the container's memory limit of ...", with
   the settings to change. It is not retried.

**Memory.** Three settings, with the spike's one finished configuration as starting values: a
3 GiB container limit, a 1 GiB heap, 2 cores. The build measures the real need with Spark's
working files on disk and may change the defaults; the measured values go to
`docs/measurements.md`. Spark and DuckDB never run at once under the lock, so Spark's limit
replaces DuckDB's 3 GB in the budget rather than adding to it.

### 7.4 The access model

Unchanged, with one more client. Spark sends `X-Iceberg-Access-Delegation: vended-credentials`
and gets per-table session credentials. Iceberg refreshes them from the endpoint the catalog
names. A unit test asserts that the runner's command and the Compose service carry no storage
key; an integration test asserts that a job runs with none.

## 8. Maintenance

### 8.1 What the job does

`spark/jobs/maintenance.py`, for every table of the warehouse, found by listing the catalog's
namespaces and tables:

1. **Audit.** Before anything is deleted, DataFrame code works out what expiry will free:
   - the snapshots to expire: older than the cutoff and not among the newest `keep`;
   - the data files and delete files each snapshot references;
   - the files that only snapshots to expire reference: a left anti join against the files of
     the snapshots that stay;
   - their count and bytes, per table.
2. **Expire.** `CALL lake.system.expire_snapshots(table => 'lake.<ns>.<table>', older_than =>
   TIMESTAMP '<cutoff>', retain_last => <keep>)`.
3. **Orphans.** `CALL lake.system.remove_orphan_files(table => ..., older_than => TIMESTAMP
   '<orphan cutoff>', prefix_listing => true)`. As a dry run it only lists.
4. **Report.** Per table: snapshots before and after, the audit's prediction, the procedure's
   deleted counts by kind, and the orphans removed. The job fails if the predicted number of
   data and delete files differs from what the procedure reports deleting.

Without `--apply`, the job runs step 1 and the dry run of step 3, takes no lock and writes
nothing.

### 8.2 Retention

| Setting (names are the builder's) | Default | Meaning |
|---|---|---|
| Snapshot age | 7 days | A snapshot older than this may be expired |
| Snapshots kept | 5 | The newest 5 of a table are never expired, whatever their age |
| Orphan age | 3 days | A file no metadata references is removed once it is this old |

A cutoff, a `keep` and a list of tables can be given for one run. An orphan cutoff newer than 24 hours is refused with a
message that says why, unless the run passes a flag meant for tests and the practice
measurement. With that flag the job calls Iceberg's action as in section 6.5, in one small
function whose comment says why it is there. No Make target and no schedule passes the flag.

### 8.3 What stays with DuckDB

Compaction (`maintenance.py`, `make compact`, `weekly_compaction`) is unchanged. After a
rewrite, the replaced files are referenced only by older snapshots; expiry deletes them once
those snapshots pass the retention. So a round's cost becomes temporary. The README's figures
for what a round copies stay true; what changes is that the copy is freed.

That takes both conditions: the older snapshots are past 7 days, and the table has more than 5.
A table that is rarely written keeps its replaced files until then. In `lakehouse` today the
default frees nothing (section 6.9).

### 8.4 What it does not free

Stated in the README:

- **Disk space, until a vacuum** (section 6.7).
- **Time travel past the retention.** That is the price, not a defect.
- **Folders of tables dropped by DuckDB**, which dbt's `--full-refresh` produces: the reclaim
  frees those (section 10).
- **Metadata files:** the catalog removes the oldest only past 100 versions.

## 9. The batch job

`spark/jobs/climate.py` reads RAW from one warehouse and writes two tables to another, through
two catalogs in one session.

| | Default | In tests |
|---|---|---|
| Source warehouse (read only, metrics reporting off) | `lakehouse_full` | the test warehouse |
| Target warehouse | `lakehouse_climate` | the test warehouse |
| Target namespace | `climate` | `climate` |
| Normal period | 1991 to 2020 | 2024 to 2025 |

### 9.1 `climate.station_month`

One row per station and month over every year in the source, with the columns of dbt's
`fct_station_month` except its surrogate key and `_is_deleted`: `station_id`, `month_start`,
`avg_tmax_c`, `avg_tmin_c`, `total_prcp_mm`, `total_snow_mm`, `days_with_tmax`,
`days_with_tmin`, `days_with_prcp`, `days_with_snow`. Partitioned by the year of `month_start`.

The rules are the dbt path's, written once more in PySpark, each as a small function on
DataFrames:

- **A valid observation:** `_deleted_at` is null, `q_flag` is null, and the element is TMAX,
  TMIN, PRCP, SNOW or SNWD (`stg_ghcn__observations`, `fct_daily_weather`).
- **A station-day** exists when it has at least one valid observation. TMAX, TMIN and PRCP are
  divided by 10; SNOW stays in mm.
- **A station-month** averages and sums its station-days as `fct_station_month` does, on exact
  decimals, so the result does not depend on the order rows arrive in.

### 9.2 `climate.station_normal`

One row per station and calendar month (1 to 12): the mean over the normal period's years of
that month's `avg_tmax_c`, `avg_tmin_c` and `total_prcp_mm`, and for each of the three, the
number of years that had a value. No minimum number of years is applied; a reader filters on
the counts.

### 9.3 Writing only what changed

The job follows the project's rule that an unchanged rerun writes no snapshot:

- on the first run it creates the table from the result;
- afterwards it computes the result, compares it with the table, and applies only the
  differences in one `MERGE`: new rows, changed rows, and rows that are gone;
- with no difference it writes nothing, and says so.

Spark's `MERGE` can delete, so no tombstone column is needed. That contrast with the dbt marts
belongs in the docs.

### 9.4 The cross-check

- **In tests:** on the fixture, `climate.station_month` equals `marts.fct_station_month`: the
  same keys, the same counts and integer sums exactly, the doubles within 1e-9 relative. DuckDB
  reads both. Exact equality of the averages is not promised, because the two engines divide
  decimals differently; the builder may tighten the tolerance if they turn out equal.
- **On real data:** a second target runs the monthly logic over `lakehouse`'s RAW (read only)
  into the namespace `climate_check` of `lakehouse_climate`, then compares it with `lakehouse`'s
  `fct_station_month` and prints the number of station-months that differ. The result is
  recorded once in `docs/measurements.md`.

### 9.5 The same aggregation in DuckDB

The README may say which engine is the better tool for this job on this machine only with both
measured. The build runs the `station_month` and `station_normal` aggregation once in DuckDB
over `lakehouse_full` (read only, 3 GB and 4 threads, result to a local file under `.tmp/`) and
records time and memory next to Spark's. The expectation, not measured, is that DuckDB is
faster on one machine. If so, the README says it, and says what Spark is here for.

## 10. Reclaiming what the catalog can delete

`src/mini_lakehouse/reclaim.py`, plain Python: Lakekeeper's REST API, and SeaweedFS's filer
through `docker compose exec -T seaweedfs weed shell` for listing and sizes, as
`docs/operations.md` already does. No storage key.

- **`purge_tables(settings)`:** drops every table of a warehouse through the catalog with purge,
  then the namespaces. It can wait until the warehouse's folder is empty.
- **Dead folders of a live warehouse.** A folder under the warehouse's prefix is dead when no
  table in the catalog has its location there. The location comes from the catalog's table
  response, not from a data file's path, so an empty table counts as live. For each dead folder
  with a metadata file: register the newest one in a namespace `reclaim`, drop it with purge,
  wait until the folder is empty, and remove the namespace at the end. A dead folder with no
  metadata file is reported, not touched.
- **Folders of deleted warehouses.** A top-level folder of the bucket is dead when no warehouse
  has it as its key prefix. For each one named on the command line: create a warehouse of that
  name, reclaim its folders as above, delete the warehouse. It never touches an existing
  warehouse.

Without `--apply` it lists folders and sizes and changes nothing. With it, it holds the writer
lock and refuses the read-only list.

**The test session's teardown** calls `purge_tables` before it deletes the warehouse, and the
`lake` fixture resets through it too. `EXERCISES.md`'s closing section and the practice
warehouse use the same helper.

## 11. Orchestration and commands

| Command | What it does | Writes to |
|---|---|---|
| `make spark-image` | Builds the image. `make setup` does not build it: the DuckDB pipeline works without it. | nothing |
| `make maintain` | The audit and the orphan dry run. `ARGS=--apply` expires and removes. | `LAKEHOUSE_WAREHOUSE`, default `lakehouse`, only with `--apply` |
| `make reclaim` | Lists dead folders. `ARGS=--apply` reclaims them. | the catalog of `LAKEHOUSE_WAREHOUSE`, only with `--apply` |
| `make climate` | The batch job | `lakehouse_climate` |
| `make climate-check` | The real-data cross-check | `lakehouse_climate`, namespace `climate_check` |
| `make test-spark` | The in-image unit tests | nothing |

`make warehouse NAME=lakehouse_climate` creates the third warehouse, as it creates any other.

**Dagster.** `defs/maintenance.py` gets an op that calls the runner with `--apply`, a job, and a
weekly schedule one hour after `weekly_compaction`. The op holds no lock itself: the runner
takes it. Like every schedule here, it runs only while `make dev` is up and it is switched on.
Switching it on is the owner's go for maintenance on `lakehouse` under the retention settings
(Emre). `docs/operations.md` says, where it lists the schedules, what this one gives up: time
travel past the retention, for good.
The batch job is not a Dagster asset: its input is another warehouse, whose runs live in a
Dagster instance of its own.

`CLAUDE.md`'s rule 9 lists the new commands that write, and names `lakehouse_climate`.

## 12. Error handling

| Failure | Behaviour |
|---|---|
| The image is not built | The runner fails before taking the lock, naming `make spark-image` |
| The catalog or the store is down | The job fails. A commit is atomic, so no partial change is visible. |
| The job is killed at the memory limit | Exit 137, reported by the runner with the limit and the settings. Not retried. |
| Another writer holds the lock | `TimeoutError` after 10 minutes, as for every writer |
| The target is on the read-only list | Refused before any container starts |
| An orphan cutoff newer than 24 hours | Refused with the reason, unless the flag is given |
| Expiry commits, then the job dies before every file is deleted | The table is correct. The files left are orphans; orphan removal takes them once they are old enough. |
| The audit's prediction differs from what the procedure deleted | The job fails after the fact and prints both. Nothing can be undone; the report is the evidence. |
| The batch job dies during its `MERGE` | The table stays at its previous snapshot; the rerun writes the same change |
| The catalog's purge has not emptied a folder in time | The reclaim stops and names the folder. The table is already dropped; if its metadata file is gone, the folder is reported as needing removal by hand (`docs/operations.md`). |
| A run outlasts its credentials | Iceberg refreshes them (section 6.8). The batch job's real duration is measured; a task running across the boundary is noted as not tested unless the full run does it. |

## 13. Testing and CI

Test first, as in the rest of the project.

- **In-image unit tests** (`make test-spark`; no services, no network): the pure DataFrame
  functions, on a few rows built in the test.
  - maintenance: which snapshots expire for a cutoff and a `keep`; which files only they
    reference;
  - the batch job: a valid observation, station-days, station-months, normals, and the
    difference between a result and a table (new, changed, gone, none).
- **Unit tests on the host** (`make test`; no Docker): the runner's command and settings, no
  storage key in either, the read-only refusal, the lock taken for writing jobs and not for
  reading ones, the 137 message, result parsing; the reclaim's choice of dead folders from
  lists of folders, tables and warehouses.
- **Integration tests** (`make test-integration`; the services and the image; the throwaway
  warehouse; the fixture):
  - **maintenance:** after a changed year, a second dbt build and a DuckDB compaction, a run
    with a cutoff of now and `keep` 1 deletes exactly the files the audit predicted (checked in
    the store); DuckDB reads every table with the same rows; the kept snapshot reads by ID and
    an expired one does not; an unchanged sync and dbt build write no snapshot; a later real
    change builds and passes dbt's tests;
  - **retention:** with the defaults on fresh tables nothing expires, and no table gets a
    snapshot or a metadata file;
  - **orphans:** a stray file and the files DuckDB's expiry cut loose are removed with the
    flag; without it a recent cutoff is refused; the default removes nothing recent; a dry run
    deletes nothing;
  - **the batch job:** the cross-check of section 9.4; a changed year is followed; an unchanged
    rerun writes no snapshot; DuckDB reads both tables;
  - **reclaim:** the folder of a table dropped by DuckDB is found and emptied; a live table's
    folder, an empty table's included, is never listed; registering a live table's metadata is
    refused by the catalog; `purge_tables` leaves an empty folder.
- **Cost.** Each Spark run costs about 30 s, so the Spark integration tests share runs through
  module-scoped fixtures and aim for about eight runs. The suite's time is measured and
  recorded.
- **CI.** The integration job builds the image, then runs the in-image unit tests and the
  integration tests. It keeps `GHCN_SOURCE_ROOT=/nonexistent`. If the measured time comes near
  the 20-minute limit, the Spark tests move to a job of their own, and the docs say so. The
  workflow must pass in a real run on GitHub.
- **Never:** a test that reads NOAA, writes to `lakehouse`, or touches `lakehouse_full` or
  `lakehouse_climate`.

## 14. Left to the builder

**Free choices:** names of modules, functions, settings, flags and Make targets; the job
scripts' argument handling; how the result line is formatted; the exact columns of the report;
how the tests look into the store (the filer, or the table's vended credentials); file and
partition sizes of `station_month`, measured before they are fixed.

**Open points, each with a fallback.** The plan settles each in the task that needs it, and
section 19 records how.

| Open point | If it does not work |
|---|---|
| Two REST catalogs in one session, one read and one written. The plan's first task. | Stop and return to Emre: every alternative changes a decision he made. |
| Reading `files` of a table as of a snapshot in Spark SQL, for the audit | The DataFrame reader with the `snapshot-id` option on the metadata table; or the `all_manifests` and `all_entries` tables |
| A `MERGE` that deletes rows that are gone | A flagged row and `WHEN MATCHED AND ... THEN DELETE`; or a second statement in the same run, with the docs saying it is two commits |
| An empty `MERGE` or an expiry with nothing to expire writing a snapshot or a metadata file | Skip the statement when there is nothing to do, as the sync does |
| pytest in the image through pip | Install it another way in the Dockerfile; the tests stay plain pytest |
| The Compose keys for the profile and the memory limit, and the flags of `docker compose run` | The runner uses `docker run` with the spike's flags |
| The Spark UI on loopback during a run, for the exercises | The job prints `explain()` output and the exercises read that |
| The catalog's purge of a large folder is slow | The reclaim polls with a generous timeout and reports progress |
| The catalog accepts the metadata of a live table for registration | The reclaim's own check is then the only guard; add a second: refuse a folder whose newest file is younger than a day |
| The default memory settings | Measure with working files on disk, then set them; record what was killed and what passed |
| The Spark tests' time on a GitHub runner | A job of their own |

## 15. Steps that wait for the owner

Nothing in this section runs without Emre's explicit go at that moment. An earlier go for one
step does not cover another.

1. **A vacuum of SeaweedFS's volumes,** during the practice measurement. He runs it himself.
   The plan gives him the command and what to check before and after (the row count of
   `lakehouse_full`, and its folder's size in the filer).
2. **A one-off expiry on `lakehouse`,** limited to `marts.fct_daily_weather` and
   `staging.stg_ghcn__observations`, keeping only the newest snapshot of each. The plan first
   shows the audit, which should name two files and 839,567,050 bytes (section 6.9).
   - **It gives up, for good,** the snapshot of each table from before the one-time compaction.
   - **It breaks** exercise 7's check, which reads `fct_daily_weather`'s first snapshot and its
     491,639,730-byte file.
   - **It leaves** every other table alone, `raw.ghcn_daily`'s 36 snapshots included, so the
     stray loads stay readable.
   - `docs/measurements.md` gets a dated section for the new state.

   Maintenance with the default retention is not part of this step: it would free nothing
   today. It starts when he switches on the weekly schedule (section 11).
3. **Reclaim in the real bucket:** the 11 dead folders of `lakehouse` (1,165,213,657 bytes),
   and the folders of deleted warehouses (`test_<hex>`, `probe_<hex>`). The plan first shows
   the dry run's list.

If he says no to 2 and 3, the README says that maintenance exists and is measured on a copy,
and that `lakehouse` itself has not been maintained. Either way it says what the default
retention frees there and when.

## 16. Measurements to record

All in `docs/measurements.md`, each with the date, the command and the machine.

- **The practice run:** load 2024 to 2026 into `practice`, build, compact every table; the
  audit's prediction; maintenance with a cutoff of now and `keep` 1, which is the largest
  effect and is labelled as such; logical bytes and disk bytes before and after; disk bytes
  after the owner's vacuum; then the same after dropping `practice` with purge.
- **Spark's cost:** the image's size and build time; a maintenance run's time and the
  container's peak memory, with working files on disk.
- **The batch job:** rows read and written, time, peak memory, files written, the size of
  Spark's working files; an unchanged rerun's time, and that it wrote no snapshot; the DuckDB
  run of section 9.5.
- **The real-data cross-check:** station-months compared and the number that differ.
- **The test suites and CI:** counts and times, on this machine and on GitHub.
- **The gated steps,** if run: before and after.

## 17. Documentation

Changed in the same commit as the behaviour, as `CLAUDE.md` asks.

- **`README.md`:**
  - the architecture diagram and the compute line;
  - a section on what Spark does here and what it does not: maintenance and one batch job, in
    local mode in one container; no cluster, no streaming; DuckDB still does the sync and dbt;
    the two engines measured on the same job;
  - "Known limitations" rewritten: what now shrinks, what still does not (section 8.4), and
    the state of `lakehouse` itself;
  - the decisions table, the commands, the tests and CI numbers.
- **`docs/architecture.md`:** the component, the access model with a third client, the
  warehouses table, who takes the lock, maintenance and the catalog's purge, the batch job.
- **`docs/operations.md`:** maintaining, reclaiming, the batch job, the vacuum, the settings,
  storage, and troubleshooting (exit 137, the 24-hour refusal, the listing error).
- **`docs/development.md`:** the layout, the three test runners, CI, and how to upgrade Spark
  and Iceberg together.
- **`docs/postponed.md`:**
  - updated: snapshot expiry and orphan cleanup; files of dropped tables and deleted
    warehouses; a second query engine; runs that outlast their credentials; STAGING and MARTS
    over the full history;
  - new: compaction with Spark (section 6.3's evidence: by partition and by delete files);
    Spark Connect; the batch job as a Dagster asset; vacuuming on a schedule; DuckDB's drop
    asking for no purge.
- **`docs/measurements.md`:** section 16.
- **`CLAUDE.md`:** the hard rules (rule 9's list; the Spark, Iceberg and checksum pins; Spark
  only through the runner), the commands, the map, the versions.
- **`docs/README.md`:** this spec and its plan.
- **`EXERCISES.md`:** written at the end, on the finished system. Exercise 8 is rewritten:
  predict by hand, in DuckDB, which files expiry will free in the practice warehouse, then
  compare with the Spark job's audit and with the store. Candidates for the new ones:
  - run maintenance with a retention of your own and watch a snapshot stop reading;
  - read the batch job's plan, find the shuffle, change the cores and the shuffle partitions,
    and measure;
  - add a `station_month_anomaly` table to the batch job, test first;
  - lower the memory limit until the job is killed, and find the evidence;
  - drop a practice table with DuckDB, find its folder, and reclaim it.

  Other exercises whose text or checks the build breaks (the opening's "nothing in this stack
  frees storage", exercise 7's check after the one-off expiry) are reported to Emre, not
  rewritten silently.

## 18. Repository layout

A starting point; the builder may adjust it.

```
spark/
├── Dockerfile                  # the image: Spark, the Iceberg jars with their checksums, pytest
├── jobs/
│   ├── session.py              # the session, the marker check, the result line
│   ├── maintenance.py          # audit, expire, orphans
│   └── climate.py              # station_month, station_normal
└── tests/                      # pytest in the image: the pure DataFrame functions
src/mini_lakehouse/
├── spark_runtime.py            # lock, read-only refusal, docker compose run, result
├── reclaim.py                  # purge_tables, dead folders
└── defs/maintenance.py         # + the Spark maintenance op, job and schedule
tests/unit/                     # the runner and the reclaim's choices
tests/integration/              # maintenance, the batch job, reclaim
compose.yaml                    # + the spark service, behind a profile
Makefile                        # + spark-image, maintain, reclaim, climate, climate-check, test-spark
```

The spike's scripts are not part of the repository. The plan may copy from section 6 what is
known to work, but nothing is built on top of the spike.

## 19. Changes during the build

One entry per open point of section 14 that a task settled, and per change to this design: what
was found, how, and the task of the plan.

- **Two REST catalogs in one session** (Task 2): run. One job read a table through the catalog
  `lake` and another through `source`, in one session; both catalogs were on the test warehouse,
  `source` with the read-only settings (`test_two_catalogs_in_one_session`). A job that writes
  through one catalog and reads through the other is first run by the batch job (Task 9).
- **pytest in the image** (Task 2): run. `pip install pytest==9.2.0` works as root in the
  Dockerfile; 9.2.0 is the version in `uv.lock` and supports the image's Python 3.10. `ENV
  PYTHONPATH` makes Spark's own PySpark importable for plain `python3`, and `make test-spark`
  passes `-p no:cacheprovider` because `spark/` is mounted read-only. The host's pytest got
  `testpaths = ["tests"]`: without it, `make test` collected `spark/tests/` and failed on
  `import pyspark`.
- **The Compose keys and the flags of `docker compose run`** (Task 2): run, so no `docker run`
  fallback. Compose 5.7.0 accepts `profiles`, `mem_limit` and `memswap_limit`:
  `docker compose --profile spark config` resolves both limits from `LAKEHOUSE_SPARK_MEMORY`, and
  in the container `memory.max` is 3 GiB and `memory.swap.max` is 0. `docker compose config
  --services` lists no `spark` without the profile. `run --rm -T -e` works as the runner passes it.
- **A failed job's output** (Task 2): spark-submit prints everything the Python job writes, its
  traceback and exit message included, on its own stdout; Spark's log and Docker's messages go to
  stderr. Seen in the first run of a missing script: Python's "can't open file" was on stdout.
  `SparkJobFailed` now ends with the last 40 lines of stderr and then of stdout, as
  `output_tail` (it was `stderr_tail`, stderr only), so a caller can match the job's own error
  text (`test_a_failed_job_s_own_message_reaches_the_exception`).
- **The catalog and a live table's metadata** (Task 4): run. Lakekeeper 0.15.1 refuses to
  register a live table's newest metadata file under another name: 409
  `AlreadyExistsException`, "The table UUID in this metadata file belongs to another table, view
  or generic table in this warehouse, possibly a dropped one"
  (`test_the_catalog_refuses_to_register_a_live_tables_metadata`). So section 14's fallback, a
  refusal of folders whose newest file is younger than a day, was not added.
- **A table whose purge is still queued** (Task 4): run. Its folder looks dead: it holds bytes
  and a metadata file, and no table is there. The catalog refuses to register that metadata with
  409 `LocationAlreadyTaken` ("... overlaps the location of a dropped table, view or generic
  table whose files a purge task will delete"), so no second purge is queued. The reclaim then
  waits for the folder to empty and counts it as reclaimed; only a folder that neither registers
  nor empties in time is an error
  (`test_a_folder_whose_purge_is_still_queued_counts_as_emptied`).
- **Views have folders** (Task 4; changes section 10): run. A view created by DuckDB gets a folder
  of its own under the warehouse's prefix, with a metadata file, and load-view gives its location
  in `metadata.location`. So a folder is dead only when no table and no view is there
  (`test_a_live_views_folder_is_not_dead`).
- **More guards in the reclaim** (Task 4; adds to section 10): after registering a folder's
  metadata file, the reclaim checks that the table's location is that folder before it drops the
  table with purge. A folder that holds a live location or lies in one is never dead. The reclaim
  refuses a warehouse whose prefix overlaps another warehouse's. The deleted-warehouse mode also
  refuses `lakehouse` and any name that is or overlaps a live warehouse's prefix: a warehouse
  named `warehouse` would get `lakehouse`'s prefix and see its tables as dead folders. It checks
  the name again once it holds the lock, and it leaves alone a warehouse of that name that has
  another prefix after the creation. `purge_tables` refuses the main warehouse unless called
  with `allow_main=True`.
- **Nested namespaces** (Task 4): run. The catalog's `GET .../namespaces` lists only top-level
  namespaces; `?parent=<name>` lists the children (`test_a_warehouse_with_nested_namespaces_is_refused`).
  The reclaim reads tables and views of top-level namespaces only, so it refuses a warehouse that
  has nested ones, whose tables would otherwise look dead. Spark can create them; DuckDB and dbt
  here do not.
- **The test session's teardown** (Task 4): `purge_tables`, then `reclaim(apply=True)` for the
  folders of tables that tests dropped with DuckDB, then `delete_warehouse`. The session's folder
  then holds no file; empty directories stay in the filer.
- **Reading a metadata table as of a snapshot** (Task 6): run, so no fallback. The form in
  Iceberg 1.12.0's `spark-queries.md` ("Time Travel with Metadata Tables") works through the
  REST catalog: `SELECT ... FROM lake.<ns>.<table>.files VERSION AS OF <snapshot id>`. The
  audit reads it once per snapshot. On the fixture, the files it predicted were exactly the
  Parquet files gone from the store after expiry, in every table
  (`test_maintenance_deletes_exactly_what_the_audit_predicted`).
- **An expiry with nothing to expire** (Task 6): run. With `expire_snapshots` called on all 12
  fixture tables where no snapshot was old enough, no table got a snapshot or a new metadata file:
  each one's `metadata-location` stayed the same. Read in Iceberg 1.12.0's source: the action
  still commits (`RemoveSnapshots.commit` sends the unchanged metadata, and the REST client posts
  an update with no changes), then reads the kept snapshots' manifests to find what to delete. So
  the job skips the call when no snapshot expires, to save that work, not to avoid a commit
  (`test_the_default_retention_expires_nothing_on_fresh_tables`).
- **The maintenance job's own checks** (Task 6; adds to section 8): before it touches the first
  table, the job refuses an orphan cutoff newer than 24 hours (unless the flag is given), a
  `--keep` below 1 (Iceberg's `retainLast` refuses it, `RemoveSnapshots.java`), and an unknown
  table in `--tables`. The flag for recent orphans works only with `--apply`: Iceberg's
  procedure makes its dry run by passing a delete function that does nothing (`deleteWith(file
  -> {})`), and the job would have to build such a Java function through PySpark's gateway; it
  does not. Both cutoffs are cut to the millisecond, because Iceberg drops the rest of a
  procedure's timestamp (`DateTimeUtil.microsToMillis`) and compares commit times in
  milliseconds; the audit then compares the same numbers. The job prints its result before the
  check of section 12, so a run that fails it still leaves the whole report in the runner's
  error.
- **Two catalogs, one read and one written** (Task 9): run. The climate job reads
  `source.raw.ghcn_daily` and writes `lake.climate.*` in one session, `source` with the
  read-only settings (`tests/integration/test_spark_climate.py`).
- **A `MERGE` that deletes rows that are gone** (Task 9): run, in the flagged form, so no second
  statement. The change set marks a gone key with `_gone`, and `WHEN MATCHED AND s._gone THEN
  DELETE` deletes it in the same `MERGE` that updates and inserts. After the fixture's changed
  year, `station_month` got 1 row updated and 1 deleted, and DuckDB found no station-month that
  differs from `fct_station_month`. The test now also deletes one row of `station_month` with
  DuckDB beforehand, so the same `MERGE` inserts 1 too: it asserts 1 inserted, 1 updated and 1
  deleted (`test_a_changed_year_is_followed_row_by_row`; the next entry).
  The `MERGE` is copy-on-write, Iceberg 1.12.0's default for `write.merge.mode`, which the job
  now sets on the tables it creates (below, "The tables' format and MERGE mode, pinned"). In a
  probe it rewrote one data file and wrote no delete file. Read: Iceberg 1.12.0's
  `spark-writes.md` gives the clauses the job uses. It also gives `WHEN NOT MATCHED BY SOURCE`,
  which the job does not use: it needs the change set anyway, to count it and to skip an empty
  one.
- **A `MERGE` next to DuckDB's delete file** (Task 9): run. A row of `station_month` that DuckDB
  had deleted (a position-delete file in the 2024 partition) was missing when Spark read the
  table, so the next run inserted it again, in the `MERGE` that also updated one row and deleted
  one. DuckDB then found no station-month that differs from `fct_station_month`
  (`test_a_changed_year_is_followed_row_by_row`). The copy-on-write `MERGE` rewrote only the 2025
  file; the 2024 file and DuckDB's delete file stayed, and the inserted row went to a new file.
  A `MERGE` that rewrites a file carrying DuckDB's delete file has not been run.
- **The tables' format and MERGE mode, pinned** (Task 9): the job creates its tables with
  `format-version` 2 and `write.merge.mode` `copy-on-write` (`DataFrameWriterV2.tableProperty`),
  Iceberg 1.12.0's defaults, so that a new default cannot change what DuckDB reads. DuckDB reads
  both back (`test_station_month_equals_dbts_month_fact`). Read: `format-version` is a reserved
  property, which Iceberg does not keep among the properties (`configuration.md`), so the test
  reads it from the metadata.
- **An empty `MERGE`** (Task 9): run. It commits a snapshot. In a probe on the fixture, a `MERGE`
  whose source was empty moved the table's main branch to a new snapshot (from 1 snapshot to 2),
  through a temporary view and through `DataFrame.mergeInto` alike. So the job counts the change
  set first and runs no `MERGE` when it is empty (`test_an_unchanged_rerun_writes_no_snapshot`).
- **A `MERGE`'s source on Spark 4.1.4** (Task 9; adds to section 9.3): run. A temporary view of a
  DataFrame that still reads an Iceberg table fails as the source: `[INTERNAL_ERROR] The Spark
  SQL phase planning failed ...`, caused by `No plan for TableReference[...]
  source.raw.ghcn_daily`. It failed with the DataFrame persisted, and with `spark.sql(..., s=df)`.
  A view of a local checkpoint works (`localCheckpoint(eager=True, storageLevel=DISK_ONLY)`, a
  signature of PySpark 4.0): its plan is the stored rows alone. So the job stores the change set
  as such a checkpoint, on the container's disk, and the `MERGE` reads it through a view.
- **One scan of RAW** (Task 9; adds to section 9.3): run. Unstored, the change set's plan read RAW
  twice: two `BatchScan source.raw.ghcn_daily` and no `ReusedExchange`, because the read for the
  gone keys is pruned to fewer columns than the read for the new rows. So the job stores the
  months as a checkpoint too, before it compares them with the table.
- **What `source_rows` counts** (Task 9): run. The snapshot summary's `total-records` counts every
  row in the data files, also one that a position-delete file removes. After the fixture's
  changed year, `raw.ghcn_daily` had `total-records` 14, `total-position-deletes` 3, and 11 rows.
  The job reports `total-records`, as planned, and the docs say what it counts.
- **The year transform** (Task 9): read. In PySpark 4.1.4, `pyspark.sql.functions.years` is
  deprecated and warns (`FutureWarning`). The job uses `pyspark.sql.functions.partitioning.years`,
  which that warning names.
- **The cross-check's source** (Task 9): `make climate-check` reads the RAW of
  `LAKEHOUSE_WAREHOUSE` (default `lakehouse`), the warehouse whose `fct_station_month` it compares
  with, so both sides read the same RAW whatever the setting. It reads dbt's table without its
  tombstones (`NOT _is_deleted`).
- **The normals' rounding** (Task 8, decided during the build; adds to section 9.2):
  `station_normal` averages each monthly figure as a decimal with 9 places (`exact` in
  `weather.py`), not as a double: a mean of doubles depends on the order the rows arrive in, so an
  unchanged rerun would find rows to rewrite. Over the full history, the normals differ from
  DuckDB's plain average of doubles by at most 4.84e-10; relative to the value, 1,688 differ by more
  than 1e-9, all close to 0 ([measurements](../../measurements.md#sparks-tables-against-duckdbs)).
  `station_month` uses no such rounding and equals DuckDB's result bit for bit in all 39,185,918
  rows.
- **The Spark tests' own CI job** (Task 10; settles section 6.10's open point and section 13's
  "if the measured time comes near the 20-minute limit"): the Spark tests moved to a job of their
  own, `spark`, before any run failed, chosen by the pytest marker `spark`. The job `integration`
  runs `-m "integration and not spark"` and builds no image. Both keep the 20-minute timeout. On
  GitHub, on 2026-12-06, the jobs took 27 s (`unit`), 4 min 59 s (`integration`) and 7 min 29 s
  (`spark`) ([measurements](../../measurements.md#the-spark-image-the-test-suites-and-ci)).
- **The memory defaults** (Task 11; section 7.3): kept as section 7.3 started them, a 3 GiB
  container, a 1 GiB heap and 2 cores. Every run recorded in `docs/measurements.md` passed with
  them, the climate job over the full history included (highest sample 2.036 GiB).
- **Spark's working files** (Task 11; section 5's decision held): the climate job over the full
  history wrote up to 57.9 GB of shuffle and checkpoint data into the container's writable layer,
  on the host's disk, and the container's removal took it away. A rerun with nothing changed
  wrote up to 56.6 GB. The docs ask for free disk before a run
  ([measurements](../../measurements.md#the-climate-job-over-the-full-history)).
- **The vacuum** (Task 11; section 6.7's "not run", section 6.10's "what a vacuum frees"): run.
  `volume.vacuum` in `weed shell` needs the shell's lock: without `lock` it answers `error: need
  to run "lock" first to continue`. The owner's vacuum of volumes 14 and 15 freed 1,259,175,535
  bytes on disk. SeaweedFS also vacuumed volumes 15 and 16 by itself, 14 minutes after
  `practice` was dropped, with nobody running a command. So its vacuum worker does work on its
  own at least sometimes; whether always, and how soon, is not known
  ([measurements](../../measurements.md#disk-space-the-vacuum)).
- **The catalog's purge of a large folder** (Task 11; section 6.10): run. `purge_tables` dropped
  `practice`'s 12 tables with purge in 4 s, and its folder went from 1,249,185,466 bytes to 0, so
  section 14's fallback for a slow purge was not needed.
- **The DuckDB run against section 9.5's expectation** (Task 11): DuckDB was faster, as expected,
  but only one year at a time: 5 min 20 s against Spark's 1 h 20 min 18 s. In one statement for
  all years, at 3 GB and 4 threads, it ran out of memory after 1 min 4 s. An attempt with 2
  threads was stopped 2 seconds after its start, when the machine ran low on memory for another
  reason, and is not measured. Spark was not tried with other settings. So the README says what
  Spark is here for, and that it is not the faster tool for this job
  ([measurements](../../measurements.md#the-same-job-in-duckdb)).
- **The real-data cross-check** (Task 11; section 9.4): run once. `make climate-check` compared
  1,342,863 station-months with `lakehouse`'s `fct_station_month`, and 0 differ
  ([measurements](../../measurements.md#the-cross-check-against-dbt-on-real-data)).
- **The Spark UI or `explain()`, for the exercises** (Task 13; section 14's open point): the
  fallback, `explain()`. The climate job takes `--explain` (`make climate ARGS=--explain`) and
  puts the text that `explain()` prints for the monthly query, before it runs, into its result as
  `plan`; the runner prints it after the tables' lines. The UI was not chosen: it lives in the
  job's driver, so it would go with the container when the job ends (`--rm`; there is no event
  log or history server here), and it would need a published port for the run, where the
  service publishes none (section 7.2). It would need a code change too: `build_session` turns
  the UI off (`spark.ui.enabled` false, `spark/jobs/session.py`). The plan stays readable after the run, on the fixture as
  on real data. Run: the plan names `BatchScan source.raw.ghcn_daily` and has two `Exchange
  hashpartitioning`, one before each grouping
  (`test_the_plan_of_the_monthly_query_is_in_the_result_when_asked`). `docker compose run` does
  take `-p` (`--help`, Compose 5.7.0), but the UI route was not built or run.
- **A guard on the climate job's deletions** (Task 13; adds to section 9.3): added during the
  build, after the task review showed that a wrong source could empty the climate tables. The
  `MERGE` deletes every row that the new result no longer has, so a run from `lakehouse`'s RAW
  into `lakehouse_climate`'s `climate` namespace, with one setting forgotten, would have deleted
  most of `station_month` and all of `station_normal` (reasoning from the `MERGE`, not run).
  The first design spec's principle for the sync, "a truncated source file must not empty a
  table", now holds for the job too: before each `MERGE`, `DeleteGuard.check` stops the job when
  the change set would delete more than `LAKEHOUSE_MAX_DELETE_SHARE` (the sync's share, default
  0.05) of the table's rows, before it writes to that table or to a later one. The runner passes
  the share; `--allow-mass-delete` (`allow_mass_delete=True` in `climate()`, and on both CLIs)
  lets a run through, as the sync's `allow_mass_delete` does
  (`test_a_source_that_would_empty_a_table_is_refused_unless_allowed`). The integration tests'
  settings already allow any share for the sync, so the changed-year test (1 of 4 rows deleted)
  passes unchanged; the new test lowers the share to the default.
- **The comparison's tolerance, kept** (final review; section 9.4): the averages turned out
  equal. Over the full history, Spark's `station_month` and the same aggregation in DuckDB were
  equal bit for bit in all 39,185,918 rows
  ([measurements](../../measurements.md#sparks-tables-against-duckdbs)), and the real-data
  cross-check found 0 station-months that differ. The doubles are still compared within 1e-9
  relative, because neither engine promises the same last digit. Section 9.4 let the builder
  tighten the tolerance; whether to do so is now the owner's call.
- **Two more refusals** (final review; adds to sections 8 and 10). With `apply` on `lakehouse`,
  `maintain` refuses a one-off retention (`older_than`, `keep`, `orphans_older_than` or `tables`)
  unless `allow_main=True` (`--allow-main`), as `purge_tables` and `make backfill-all` refuse the
  main warehouse: an exercise's cutoff of now with `keep` 1, pasted into a session on `lakehouse`,
  would have expired all but one of `raw.ghcn_daily`'s 36 snapshots for good (reasoning from the
  rule). The weekly schedule and a plain `--apply` pass no override and are not affected
  (`test_a_one_off_retention_on_the_main_warehouse_is_refused_unless_allowed`,
  `test_the_retention_settings_and_a_dry_run_on_the_main_warehouse_need_no_flag`).
  `purge_tables` now also refuses the climate warehouse (`settings.climate_warehouse`), and the
  same flag lets it through (`test_purge_tables_refuses_the_climate_warehouse_unless_allowed`).
  In the tests the throwaway warehouse is the climate job's target as well, so the fixtures that
  purge it pass the flag.
- **The Spark tests' runs** (final review; section 13's "about eight runs"): the Spark
  integration tests start 22 Spark containers, one per Spark run, not about eight. Most tests
  check what one run does, so they need a run of their own; the two larger modules share their
  setup through module-scoped fixtures (`churned`, and since the final review `first_run` in the
  climate module, for the tests that leave RAW as it is). On the measured machine the 25 tests
  took 543.10 s; on GitHub the `spark` job took 11 min 42 s at baf1438 and 9 min 50 s at
  0f363d4, within its 20 minutes
  ([measurements](../../measurements.md#the-spark-image-the-test-suites-and-ci)).
