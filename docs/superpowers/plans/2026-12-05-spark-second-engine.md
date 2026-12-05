# Spark as a Second Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add Spark 4.1.4 with Iceberg 1.12.0 as a second engine that expires snapshots, removes orphan files and builds two climate tables over the full history, plus a catalog-side reclaim of dead folders, all without a storage key in any client.

**Architecture:** A host runner (`spark_runtime`) takes the writer lock and runs `spark-submit` on a PySpark job script in a memory-limited Compose container, as `dbt_runtime` runs dbt. The job scripts keep their logic in small, pure DataFrame functions that are unit-tested inside the image. Reclaiming dropped tables' folders is plain Python against Lakekeeper's REST API, which does the deleting itself.

**Tech Stack:** Spark 4.1.4 (image `apache/spark:4.1.4-scala2.13-java21-python3-ubuntu`, Python 3.10.12 inside), Iceberg 1.12.0 (`iceberg-spark-runtime-4.1_2.13`, `iceberg-aws-bundle`), Docker Compose 5.7, and the existing stack: Python 3.13, uv, DuckDB 2.0.1, dbt-oss 2.0.11, Dagster 1.13.31, Lakekeeper 0.15.1, SeaweedFS 4.36, pytest, ruff, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-12-05-spark-second-engine-design.md`. Read it before any task. Section 6 is what the spike verified, with the exact settings and calls that worked; section 14 lists the open points and their fallbacks; section 15 lists the steps that wait for the owner.

## Global Constraints

- Work on the branch `spark-second-engine`. Commit after every task; the owner allowed commits on 2026-12-05. **Do not push** until Task 10, and there only on his word. End every commit message with the session attribution line the harness provides.
- Every hard rule in `CLAUDE.md` applies. In particular: never write to `lakehouse_full`; write to `lakehouse` only in Task 14, on the owner's explicit go; tests never read NOAA and never write to `lakehouse`.
- Pins: `apache/spark:4.1.4-scala2.13-java21-python3-ubuntu`, Iceberg 1.12.0. The Spark tag, the Iceberg version and the two jar checksums change together.
- No storage key in any Spark setting, image, Compose environment or test. Spark's catalog settings are exactly those of spec section 6.2.
- Spark runs only through `mini_lakehouse.spark_runtime`. Never start two Spark containers at once on this machine.
- Nothing of Spark's is mounted from `/tmp` (it is RAM-backed here). Spark's working files stay inside the container.
- Job scripts and their tests must run on Python 3.10 (the image's). The host package stays on Python 3.13.
- Procedures are called with the catalog in the table name: `table => 'lake.<ns>.<table>'`.
- Deleting is opt-in: without `--apply`, `maintain` and `reclaim` change nothing. Deletions in shell commands are separate, visible steps that name what they delete.
- Rule 13: before using a flag, config key, procedure argument or metadata table that spec section 6 does not mark "Run", check it against Iceberg 1.12.0's docs or source, or `--help`. When an open point of spec section 14 is settled, add a line to spec section 19.
- Test first: write the test, watch it fail, implement, watch it pass, commit.
- Docs change in the same commit as the behaviour: the task that adds a command or a rule updates `CLAUDE.md` and the guide that describes it. Text that carries a measured number waits for Task 11's measurements and is written in Task 12.
- Numbers in docs come only from `docs/measurements.md`, with the date, the command and the machine.

## Review Focus

Conditions the spec implies but does not spell out as tests. Each is pinned by a test in the task named.

1. **A table that was created and never written, or a warehouse with no table:** maintenance reports it with zero snapshots and succeeds. Tasks 5 and 6.
2. **A job script started without the runner** (`spark-submit` by hand): it exits non-zero with a message naming `python -m mini_lakehouse.spark_runtime`, before it opens a session. Task 2.
3. **The image is not built, or Docker is not running:** the runner fails before it takes the lock, with a message naming `make spark-image`. Task 1.
4. **`--tables` names a table that does not exist:** the job fails before it expires anything and lists the tables it knows. Task 6.
5. **A station-month with no value for a measure** (no TMAX all month), and **a source without `raw.ghcn_daily`:** the average is NULL with a count of 0, not an error or NaN; a missing source table fails with a message naming it and writes nothing. Tasks 8 and 9.

---

## File Structure

```
spark/
  Dockerfile                     the image: base, two jars checked by SHA-256, pytest, PYTHONPATH (Task 2)
  jobs/
    session.py                   require_runtime, build_session, emit_result (Task 2)
    ping.py                      smoke job: row counts through one or two catalogs (Task 2)
    audit.py                     pure: snapshots_to_expire, files_only_expired (Task 5)
    maintenance.py               the job: audit, expire, orphans, report (Task 6)
    weather.py                   pure: valid_observations, station_days, station_months,
                                 station_normals, changes (Task 8)
    climate.py                   the job: station_month, station_normal (Task 9)
  tests/
    conftest.py                  a local SparkSession, no catalog (Task 2)
    test_session.py, test_audit.py, test_weather.py
src/mini_lakehouse/
  settings.py                    + the Spark, retention, read-only and climate settings (Task 1)
  spark_runtime.py               spark_command, run_spark, maintain, climate; the CLI (Tasks 1, 6, 9)
  catalog.py                     Lakekeeper REST helpers, moved out of the tests' conftest (Task 3)
  store.py                       reads of SeaweedFS's filer through `weed shell` (Task 3)
  reclaim.py                     purge_tables, dead folders, the CLI (Tasks 3, 4)
  climate_check.py               differing_station_months; the real-data cross-check CLI (Task 9)
  defs/maintenance.py            + spark_maintenance op, job, weekly schedule (Task 7)
tests/unit/                      test_spark_runtime.py, test_store.py, test_reclaim.py, + test_settings.py, test_definitions.py
tests/integration/               test_spark_session.py, test_reclaim.py, test_spark_maintenance.py, test_spark_climate.py, + conftest.py
compose.yaml                     + service `spark`, profile `spark` (Task 2)
Makefile                         + spark-image, test-spark, maintain, reclaim, climate, climate-check
.github/workflows/ci.yml         + image build and the Spark tests (Task 10)
```

---

### Task 1: Settings and the runner

**Files:**
- Modify: `src/mini_lakehouse/settings.py`
- Create: `src/mini_lakehouse/spark_runtime.py`
- Test: `tests/unit/test_settings.py`, `tests/unit/test_spark_runtime.py`

**Interfaces:**
- Produces, in `Settings` (all read by `from_env`):

  | Field | Variable | Default |
  |---|---|---|
  | `spark_memory: str` | `LAKEHOUSE_SPARK_MEMORY` | `"3g"` |
  | `spark_heap: str` | `LAKEHOUSE_SPARK_HEAP` | `"1g"` |
  | `spark_cores: int` | `LAKEHOUSE_SPARK_CORES` | `2` |
  | `expire_days: int` | `LAKEHOUSE_EXPIRE_DAYS` | `7` |
  | `expire_keep: int` | `LAKEHOUSE_EXPIRE_KEEP` | `5` |
  | `orphan_days: int` | `LAKEHOUSE_ORPHAN_DAYS` | `3` |
  | `read_only_warehouses: tuple[str, ...]` | `LAKEHOUSE_READ_ONLY_WAREHOUSES` (comma-separated) | `("lakehouse_full",)` |
  | `climate_source: str` | `LAKEHOUSE_CLIMATE_SOURCE` | `"lakehouse_full"` |
  | `climate_warehouse: str` | `LAKEHOUSE_CLIMATE_WAREHOUSE` | `"lakehouse_climate"` |

- Produces, in `spark_runtime.py`:
  - `SPARK_ENV_MARKER = "LAKEHOUSE_SPARK_RUNTIME"`, `COMPOSE_CATALOG_URI = "http://lakekeeper:8181/catalog"`, `JOBS_DIR = "/opt/mini-lakehouse/spark/jobs"`, `RESULT_PREFIX = "RESULT "`
  - `class ReadOnlyWarehouse(RuntimeError)`, `class SparkUnavailable(RuntimeError)`, `class SparkJobFailed(RuntimeError)` (attributes `returncode: int`, `stderr_tail: str`)
  - `catalog_conf(name: str, warehouse: str, *, read_only: bool = False) -> dict[str, str]`
  - `spark_command(script: str, args: Sequence[str], settings: Settings, catalogs: Mapping[str, str], read_only: Collection[str] = ()) -> list[str]`
  - `parse_result(stdout: str) -> dict`
  - `run_spark(script: str, args: Sequence[str], settings: Settings, *, catalogs: Mapping[str, str], writes: bool, read_only: Collection[str] = ()) -> dict`

- [ ] **Step 1: Write the failing tests**

`tests/unit/test_settings.py` (add):

```python
def test_spark_and_retention_defaults(monkeypatch):
    for name in list(os.environ):
        if name.startswith("LAKEHOUSE_"):
            monkeypatch.delenv(name)
    s = Settings.from_env()
    assert (s.spark_memory, s.spark_heap, s.spark_cores) == ("3g", "1g", 2)
    assert (s.expire_days, s.expire_keep, s.orphan_days) == (7, 5, 3)
    assert s.read_only_warehouses == ("lakehouse_full",)
    assert (s.climate_source, s.climate_warehouse) == ("lakehouse_full", "lakehouse_climate")


def test_read_only_warehouses_is_a_comma_separated_list(monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_READ_ONLY_WAREHOUSES", "lakehouse_full, archive")
    assert Settings.from_env().read_only_warehouses == ("lakehouse_full", "archive")
    monkeypatch.setenv("LAKEHOUSE_READ_ONLY_WAREHOUSES", "")
    assert Settings.from_env().read_only_warehouses == ()
```

`tests/unit/test_spark_runtime.py`. `S` is `dataclasses.replace(Settings.from_env(), warehouse="w1", lock_path=tmp_path / "lock")` from a fixture; `fake_run` records its calls and returns a `CompletedProcess` with a chosen return code, stdout and stderr, and is installed with `monkeypatch.setattr(spark_runtime.subprocess, "run", ...)`.

```python
def test_catalog_conf_is_exactly_the_verified_settings():
    assert catalog_conf("lake", "w1") == {
        "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lake.catalog-impl": "org.apache.iceberg.rest.RESTCatalog",
        "spark.sql.catalog.lake.uri": "http://lakekeeper:8181/catalog",
        "spark.sql.catalog.lake.warehouse": "w1",
        "spark.sql.catalog.lake.header.X-Iceberg-Access-Delegation": "vended-credentials",
    }
    extra = catalog_conf("source", "w2", read_only=True)
    assert extra["spark.sql.catalog.source.rest-metrics-reporting-enabled"] == "false"


def test_command_runs_spark_submit_in_the_compose_service(S):
    cmd = spark_command("maintenance.py", ["--apply"], S, {"lake": "w1"})
    assert cmd[:7] == ["docker", "compose", "--profile", "spark", "run", "--rm", "-T"]
    assert ["-e", "LAKEHOUSE_SPARK_RUNTIME=1"] == cmd[7:9]
    assert cmd[9:11] == ["spark", "/opt/spark/bin/spark-submit"]
    assert cmd[cmd.index("--master") + 1] == "local[2]"
    assert cmd[cmd.index("--driver-memory") + 1] == "1g"
    assert "spark.sql.session.timeZone=UTC" in cmd
    assert "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions" in cmd
    assert cmd[-2:] == ["/opt/mini-lakehouse/spark/jobs/maintenance.py", "--apply"]


def test_no_storage_key_anywhere_in_the_command(S):
    text = " ".join(spark_command("ping.py", [], S, {"lake": "w1"})).lower()
    for word in ("access-key", "secret", "session-token", "seaweed", "aws_"):
        assert word not in text


def test_parse_result_takes_the_last_result_line():
    out = 'noise\nRESULT {"a": 1}\nmore\nRESULT {"a": 2}\n'
    assert parse_result(out) == {"a": 2}
    with pytest.raises(SparkJobFailed):
        parse_result("no result here")


def test_a_writing_job_refuses_a_read_only_warehouse_before_anything_runs(S, fake_run):
    with pytest.raises(ReadOnlyWarehouse, match="lakehouse_full"):
        run_spark("maintenance.py", [], S, catalogs={"lake": "lakehouse_full"}, writes=True)
    assert fake_run.calls == []


def test_a_read_only_catalog_may_be_on_the_list(S, fake_run):
    fake_run.stdout = 'RESULT {"ok": true}\n'
    result = run_spark("climate.py", [], S, catalogs={"lake": "w1", "source": "lakehouse_full"},
                       writes=True, read_only=("source",))
    assert result == {"ok": True}


def test_a_writing_job_holds_the_writer_lock_and_a_reading_one_does_not(S, fake_run):
    fake_run.stdout = 'RESULT {}\n'
    with writer_lock(S):
        run_spark("ping.py", [], S, catalogs={"lake": "w1"}, writes=False)   # does not wait
    def assert_locked(*a, **k):   # called as subprocess.run: the lock must be taken by now
        with pytest.raises(TimeoutError):
            with writer_lock(S, timeout_seconds=0.2):
                pass
        return fake_run.completed()
    fake_run.side_effect = assert_locked
    run_spark("maintenance.py", [], S, catalogs={"lake": "w1"}, writes=True)


def test_the_memory_limit_reaches_compose_through_the_environment(S, fake_run):
    fake_run.stdout = 'RESULT {}\n'
    run_spark("ping.py", [], S, catalogs={"lake": "w1"}, writes=False)
    assert fake_run.calls[-1].kwargs["env"]["LAKEHOUSE_SPARK_MEMORY"] == "3g"


def test_exit_137_is_reported_as_the_memory_limit(S, fake_run):
    fake_run.returncode = 137
    with pytest.raises(SparkJobFailed, match="memory limit of 3g.*LAKEHOUSE_SPARK_MEMORY"):
        run_spark("ping.py", [], S, catalogs={"lake": "w1"}, writes=False)


def test_a_missing_image_or_docker_fails_before_the_lock_naming_make_spark_image(S, fake_run):
    fake_run.image_missing = True      # `docker image inspect mini-lakehouse-spark` exits 1
    with writer_lock(S):               # would time out if the runner asked for the lock first
        with pytest.raises(SparkUnavailable, match="make spark-image"):
            run_spark("maintenance.py", [], S, catalogs={"lake": "w1"}, writes=True)
```

- [ ] **Step 2: Run them and see them fail**

Run: `uv run pytest tests/unit/test_settings.py tests/unit/test_spark_runtime.py -q`
Expected: FAIL (`AttributeError` on the new settings; `ModuleNotFoundError: mini_lakehouse.spark_runtime`).

- [ ] **Step 3: Add the nine fields to `Settings`**

Other code builds `Settings` only through `from_env` and `dataclasses.replace`; check with `grep -rn "Settings(" src tests` and fix any positional construction.

- [ ] **Step 4: Implement `spark_runtime.py`**

The order inside `run_spark`: the read-only check (the warehouses of every catalog not named in `read_only`, when `writes`); then `docker image inspect mini-lakehouse-spark` (a non-zero exit or `FileNotFoundError` raises `SparkUnavailable`); then the lock when `writes`; then `subprocess.run(spark_command(...), cwd=REPO_ROOT, env={**os.environ, "LAKEHOUSE_SPARK_MEMORY": settings.spark_memory}, capture_output=True, text=True, check=False)`. A non-zero exit raises `SparkJobFailed` with the last 40 lines of stderr; 137 gets the message the test asks for. The command passes each setting as `--conf key=value`. Docstring: like `run_dbt`, never call it while the same process holds the lock.

- [ ] **Step 5: Run the tests and `make lint`**

Run: `uv run pytest tests/unit -q && make lint`
Expected: PASS, and the existing 82 unit tests still pass.

- [ ] **Step 6: Commit**

```bash
git add src/mini_lakehouse/settings.py src/mini_lakehouse/spark_runtime.py tests/unit/test_settings.py tests/unit/test_spark_runtime.py
git commit -m "Spark runner: settings, the command, the lock and the read-only refusal"
```

---

### Task 2: The image, the Compose service and a first job

Settles three open points of spec section 14: two REST catalogs in one session, pytest in the image, and the Compose keys.

**Files:**
- Create: `spark/Dockerfile`, `spark/jobs/session.py`, `spark/jobs/ping.py`, `spark/tests/conftest.py`, `spark/tests/test_session.py`
- Modify: `compose.yaml`, `Makefile`, `tests/integration/conftest.py`
- Test: `tests/integration/test_spark_session.py`

**Interfaces:**
- Consumes: `run_spark`, `SPARK_ENV_MARKER`, `RESULT_PREFIX` (Task 1).
- Produces:
  - the image `mini-lakehouse-spark`; `make spark-image`; `make test-spark`
  - `spark/jobs/session.py`: `require_runtime() -> None` (raises `SystemExit` with a message when the marker is not in the environment), `build_session(app: str) -> SparkSession` (calls `require_runtime` first; sets the log level to `WARN`), `emit_result(result: dict) -> None` (prints `RESULT ` plus one line of JSON, last)
  - `spark/jobs/ping.py <catalog.ns.table> [<catalog.ns.table> ...]`: result `{"job": "ping", "spark": "<version>", "rows": {"<table>": <count>, ...}}`
  - `spark/tests/conftest.py`: a session-scoped fixture `spark` (`local[1]`, no catalog, UI off, `spark.sql.session.timeZone=UTC`, `spark.sql.shuffle.partitions=1`)
  - in `tests/integration/conftest.py`: `spark_job(test_settings)`, a fixture returning `lambda script, *args, writes=False, catalogs=None, read_only=(): run_spark(...)` with `catalogs` defaulting to `{"lake": test_settings.warehouse}`

- [ ] **Step 1: Write the Dockerfile**

`FROM apache/spark:4.1.4-scala2.13-java21-python3-ubuntu`. As root: download the two jars of spec section 6.1 from `https://repo1.maven.org/maven2/org/apache/iceberg/<artifact>/1.12.0/` into `/opt/spark/jars/`, and check each with `sha256sum -c` against a value written in the Dockerfile; `pip install pytest` at a pinned version. Take the two checksums from Maven Central's `.sha256` files and confirm them against the downloaded jars. Then `ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip` and `USER spark`. If pip cannot install pytest, see spec section 14.

- [ ] **Step 2: Add the Compose service and the Make targets**

Service `spark`: `image: mini-lakehouse-spark`, `build: ./spark`, `profiles: ["spark"]`, a memory limit and an equal memory-plus-swap limit of `${LAKEHOUSE_SPARK_MEMORY:-3g}`, the volume `./spark:/opt/mini-lakehouse/spark:ro`, no `environment`, no `ports`, no `depends_on`. Check the two limit keys with `docker compose --profile spark config`; if Compose rejects them, use the spec's fallback and record it.

```make
spark-image:
	docker compose --profile spark build spark

test-spark:
	docker compose --profile spark run --rm -T spark python3 -m pytest -p no:cacheprovider /opt/mini-lakehouse/spark/tests
```

- [ ] **Step 3: Build, and check the limit is real**

Run: `make spark-image && docker compose --profile spark run --rm -T spark cat /sys/fs/cgroup/memory.max`
Expected: the build passes both checksum checks, and the second command prints `3221225472`.

- [ ] **Step 4: Write the failing in-image tests** (`spark/tests/test_session.py`)

```python
def test_a_job_refuses_to_start_without_the_runner(monkeypatch):
    monkeypatch.delenv("LAKEHOUSE_SPARK_RUNTIME", raising=False)
    with pytest.raises(SystemExit) as err:
        session.require_runtime()
    assert "python -m mini_lakehouse.spark_runtime" in str(err.value)


def test_emit_result_prints_one_parseable_line(capsys):
    session.emit_result({"job": "x", "n": 1})
    assert capsys.readouterr().out.splitlines()[-1] == 'RESULT {"job": "x", "n": 1}'


def test_a_local_session_works(spark):
    assert spark.range(3).count() == 3
```

- [ ] **Step 5: Run them and see them fail, then write `session.py` and `conftest.py`**

Run: `make test-spark`
Expected first: FAIL (`ModuleNotFoundError: session`). `conftest.py` puts `/opt/mini-lakehouse/spark/jobs` on `sys.path`. After the code: 3 passed.

- [ ] **Step 6: Write the failing integration tests** (`tests/integration/test_spark_session.py`)

```python
pytestmark = pytest.mark.integration


def test_spark_reads_what_duckdb_wrote_with_no_storage_key(lake, src, spark_job):
    load_raw(lake, src)
    result = spark_job("ping.py", "lake.raw.ghcn_daily", "lake.raw.ghcn_stations")
    assert result["spark"] == "4.1.4"
    assert result["rows"] == {"lake.raw.ghcn_daily": 10, "lake.raw.ghcn_stations": 5}


def test_two_catalogs_in_one_session(lake, src, spark_job, test_settings):
    load_raw(lake, src)
    w = test_settings.warehouse
    result = spark_job("ping.py", "lake.raw.ghcn_states", "source.raw.ghcn_countries",
                       catalogs={"lake": w, "source": w}, read_only=("source",))
    assert result["rows"] == {"lake.raw.ghcn_states": 3, "source.raw.ghcn_countries": 3}


def test_the_spark_service_gets_no_secret_and_publishes_no_port():
    config = json.loads(subprocess.run(
        ["docker", "compose", "--profile", "spark", "config", "--format", "json"],
        capture_output=True, text=True, check=True, cwd=REPO_ROOT).stdout)
    service = config["services"]["spark"]
    assert not service.get("environment") and not service.get("ports")
    assert service["profiles"] == ["spark"]


def test_make_up_does_not_start_spark():
    names = subprocess.run(["docker", "compose", "ps", "--services"], capture_output=True,
                           text=True, check=True, cwd=REPO_ROOT).stdout.split()
    assert "spark" not in names
```

- [ ] **Step 7: Run them and see them fail, then write `ping.py`**

Run: `uv run pytest tests/integration/test_spark_session.py -m integration -q`
Expected first: FAIL (no such script). After the code: 4 passed.

**If `test_two_catalogs_in_one_session` cannot be made to pass, stop and report to the owner** (spec section 14): do not work around it.

- [ ] **Step 8: Docs, lint, commit**

`CLAUDE.md`: the commands `make spark-image` and `make test-spark`; a hard rule "Spark runs only through `mini_lakehouse.spark_runtime`; the Spark tag, the Iceberg version and the two jar checksums in `spark/Dockerfile` change together"; the pins; `spark/` in the map. `docs/development.md`: the image and the in-image test runner. Spec section 19: how the three open points were settled.

```bash
git add spark compose.yaml Makefile tests/integration CLAUDE.md docs/development.md docs/superpowers/specs/2026-12-05-spark-second-engine-design.md
git commit -m "Spark image and Compose service; a first job reads through vended credentials"
```

---

### Task 3: Catalog helpers, the filer, and a teardown that leaves nothing

**Files:**
- Create: `src/mini_lakehouse/catalog.py`, `src/mini_lakehouse/store.py`, `src/mini_lakehouse/reclaim.py`
- Modify: `tests/integration/conftest.py`
- Test: `tests/unit/test_store.py`, `tests/integration/test_reclaim.py`

**Interfaces:**
- Produces, in `catalog.py` (the management helpers move here from `tests/integration/conftest.py`, which re-exports them under the same names):
  - `management(path: str, method: str = "GET", body: dict | None = None, *, settings: Settings | None = None) -> dict | None`
  - `rest(settings: Settings, path: str, method: str = "GET", body: dict | None = None) -> dict | None`: a call under `/catalog/v1/<prefix of settings.warehouse>`; raises `CatalogError(status, body)` on an HTTP error
  - `warehouse_id(name: str) -> str`, `warehouse_prefixes() -> dict[str, str]` (warehouse name to key prefix)
  - `tables(settings) -> list[tuple[str, str]]` and `views(settings) -> list[tuple[str, str]]` (namespace, name), `namespaces(settings) -> list[str]`
  - `table_location(settings, namespace: str, table: str) -> str` (the `metadata.location` of the load-table response)
  - `drop_table(settings, namespace, table, *, purge: bool) -> None` (always sends `purgeRequested` explicitly)
  - `register_table(settings, namespace, name, metadata_location: str) -> None`
- Produces, in `store.py` (reads only, through `docker compose exec -T seaweedfs weed shell`):
  - `BUCKET_ROOT = "/buckets/lakehouse"`, `to_filer_path(s3_uri: str) -> str`, `to_s3_uri(filer_path: str) -> str`
  - `parse_du(output: str) -> int`, `parse_ls(output: str) -> list[str]` (entry names, no trailing `/`, no prompt lines)
  - `folder_bytes(path: str) -> int`, `entries(path: str) -> list[str]`, `metadata_files(table_folder: str) -> list[str]` (full filer paths of `*.metadata.json`, sorted so the newest is last)
- Produces, in `reclaim.py`:
  - `purge_tables(settings: Settings, *, wait: bool = True, timeout: float = 120.0) -> int`: drops every view, every table with purge, then every namespace; returns the number of tables; with `wait`, polls until the warehouse's folder holds 0 bytes or raises `TimeoutError` naming the folder
  - `warehouse_folder(settings) -> str` (the filer path, from the warehouse's key prefix)

- [ ] **Step 1: Capture real filer output for the parser tests**

Run `fs.du` and `fs.ls` and `fs.ls -l` on `/buckets/lakehouse` through `weed shell` (read only) and paste the outputs into `tests/unit/test_store.py` as constants. `fs.du` prints lines like `block: 106\tlogical size:    197098\t/buckets/lakehouse/<name>`.

- [ ] **Step 2: Write the failing tests**

`tests/unit/test_store.py`: `parse_du(DU_SAMPLE) == <the number in the sample>`; `parse_du` of a folder that does not exist (capture that output too) `== 0`; `parse_ls(LS_SAMPLE)` equals the names in the sample; `to_filer_path("s3://lakehouse/w/t/data/a.parquet") == "/buckets/lakehouse/w/t/data/a.parquet"` and `to_s3_uri` reverses it.

`tests/integration/test_reclaim.py`:

```python
def test_purge_tables_leaves_an_empty_folder(tmp_path):
    name = f"test_{uuid.uuid4().hex[:8]}"
    create_warehouse(name)
    settings = dataclasses.replace(Settings.from_env(), warehouse=name, max_delete_share=1.0,
                                   lock_path=tmp_path / "lock")
    try:
        con = connect(settings)
        load_raw(con, make_source(tmp_path / "src"))
        con.execute("CREATE TABLE lake.raw.never_written (x INTEGER)")
        con.close()
        assert store.folder_bytes(warehouse_folder(settings)) > 0
        assert purge_tables(settings) == 6
        assert store.folder_bytes(warehouse_folder(settings)) == 0
        assert catalog.namespaces(settings) == []
    finally:
        management(f"/management/v1/warehouse/{warehouse_id(name)}", "DELETE")


def test_duckdbs_drop_asks_for_no_purge_and_the_catalogs_does(lake, test_settings):
    lake.execute("CREATE SCHEMA lake.d")
    for t in ("a", "b"):
        lake.execute(f"CREATE TABLE lake.d.{t} AS SELECT 1 AS x")
    a = store.to_filer_path(catalog.table_location(test_settings, "d", "a"))
    b = store.to_filer_path(catalog.table_location(test_settings, "d", "b"))
    lake.execute("DROP TABLE lake.d.a")
    catalog.drop_table(test_settings, "d", "b", purge=True)
    wait_until(lambda: store.folder_bytes(b) == 0, timeout=60)
    assert store.folder_bytes(a) > 0
```

(`wait_until` is a small polling helper in `tests/integration/conftest.py`.)

- [ ] **Step 3: Run them and see them fail; implement `catalog.py`, `store.py`, `purge_tables`**

Run: `uv run pytest tests/unit/test_store.py -q && uv run pytest tests/integration/test_reclaim.py -m integration -q`

- [ ] **Step 4: Use it in the test session**

In `tests/integration/conftest.py`: the session teardown calls `purge_tables(settings)` and then deletes the warehouse; the `lake` fixture calls `purge_tables(test_settings, wait=False)` in place of `reset_lake(con)`. Keep `reset_lake` as it is: `EXERCISES.md` uses it. If a connection opened before the purge still lists dropped tables, make `lake` open its connection after the purge.

- [ ] **Step 5: Show that a session leaves nothing**

Run: `uv run pytest tests/integration/test_sync.py -m integration -q -s`, with one temporary line in the session teardown printing `store.folder_bytes(warehouse_folder(settings))` after the purge; remove the line afterwards.
Expected: it prints 0, and `fs.ls /buckets/lakehouse` shows no new `test_<hex>` entry.

- [ ] **Step 6: Run both suites, lint, docs, commit**

Run: `make test && make test-integration && make lint`
`docs/development.md` ("The test warehouse": the files no longer stay), `docs/architecture.md` (the warehouses table's "its folder stays").

```bash
git commit -m "Catalog and filer helpers; the test session purges its tables and leaves no files"
```

---

### Task 4: Reclaiming dead folders

**Files:**
- Modify: `src/mini_lakehouse/reclaim.py`, `Makefile`
- Test: `tests/unit/test_reclaim.py`, `tests/integration/test_reclaim.py`

**Interfaces:**
- Consumes: `catalog.*`, `store.*`, `purge_tables` (Task 3); `writer_lock`.
- Produces:
  - `dead_folders(live_locations: Iterable[str], folders: Iterable[str]) -> list[str]` (pure; both as filer paths)
  - `dead_prefixes(warehouse_prefixes: Iterable[str], top_level: Iterable[str]) -> list[str]` (pure)
  - `@dataclass(frozen=True) class Folder: path: str; bytes: int; metadata_file: str | None`
  - `find_dead(settings) -> list[Folder]`
  - `reclaim(settings, *, apply: bool, timeout: float = 600.0) -> list[Folder]`: without `apply` returns `find_dead`; with it, holds the writer lock, refuses the read-only list (`ReadOnlyWarehouse`), and for each folder with a metadata file registers it as `reclaim.r<n>`, drops it with purge and waits until the folder holds 0 bytes; removes the namespace `reclaim` at the end; returns the folders it emptied
  - `reclaim_deleted_warehouse(name: str, settings, *, apply: bool) -> list[Folder]`: refuses a name that is a live warehouse or on the read-only list; with `apply`, creates the warehouse with `docker compose run --rm -T lakekeeper-setup <name>`, reclaims, deletes the warehouse
  - `python -m mini_lakehouse.reclaim [--apply] [--deleted-warehouse NAME ...] [--list-deleted]`; `make reclaim` passes `$(ARGS)`

- [ ] **Step 1: Write the failing unit tests**

```python
R = "/buckets/lakehouse/w"

def test_a_folder_is_dead_when_no_table_lives_there():
    live = [f"{R}/t1", f"{R}/t2"]
    assert dead_folders(live, [f"{R}/t1", f"{R}/t2", f"{R}/x", f"{R}/y"]) == [f"{R}/x", f"{R}/y"]
    assert dead_folders(live, [f"{R}/t1"]) == []
    assert dead_folders([f"{R}/t1/"], [f"{R}/t1"]) == []          # a trailing slash is the same folder


def test_a_top_level_folder_is_dead_when_no_warehouse_has_its_prefix():
    assert dead_prefixes(["warehouse", "lakehouse_full"],
                         ["warehouse", "lakehouse_full", "test_0064e624"]) == ["test_0064e624"]


def test_deleted_warehouse_mode_refuses_a_live_or_read_only_name(monkeypatch, S):
    monkeypatch.setattr(reclaim.catalog, "warehouse_prefixes", lambda: {"lakehouse": "warehouse", "lakehouse_full": "lakehouse_full"})
    for name in ("lakehouse", "lakehouse_full"):
        with pytest.raises(ReadOnlyWarehouse if name == "lakehouse_full" else ValueError):
            reclaim_deleted_warehouse(name, S, apply=True)


def test_reclaim_refuses_a_read_only_warehouse(S):
    with pytest.raises(ReadOnlyWarehouse):
        reclaim.reclaim(dataclasses.replace(S, warehouse="lakehouse_full"), apply=True)
```

- [ ] **Step 2: Write the failing integration tests**

```python
def test_a_table_dropped_by_duckdb_is_found_and_reclaimed(lake, test_settings):
    lake.execute("CREATE SCHEMA lake.d")
    lake.execute("CREATE TABLE lake.d.gone AS SELECT range AS x FROM range(100)")
    lake.execute("CREATE TABLE lake.d.kept AS SELECT 1 AS x")
    lake.execute("CREATE TABLE lake.d.empty (x INTEGER)")
    gone = store.to_filer_path(catalog.table_location(test_settings, "d", "gone"))
    lake.execute("DROP TABLE lake.d.gone")
    found = reclaim.find_dead(test_settings)
    assert [f.path for f in found] == [gone] and found[0].bytes > 0 and found[0].metadata_file
    assert reclaim.reclaim(test_settings, apply=False) == found       # a dry run changes nothing
    assert store.folder_bytes(gone) > 0
    assert [f.path for f in reclaim.reclaim(test_settings, apply=True)] == [gone]
    assert store.folder_bytes(gone) == 0
    assert reclaim.find_dead(test_settings) == []
    assert "reclaim" not in catalog.namespaces(test_settings)
    assert lake.execute("SELECT count(*) FROM lake.d.kept").fetchone() == (1,)
    assert lake.execute("SELECT count(*) FROM lake.d.empty").fetchone() == (0,)


def test_the_catalog_refuses_to_register_a_live_tables_metadata(lake, test_settings):
    lake.execute("CREATE SCHEMA lake.d")
    lake.execute("CREATE TABLE lake.d.live AS SELECT 1 AS x")
    folder = store.to_filer_path(catalog.table_location(test_settings, "d", "live"))
    newest = store.to_s3_uri(store.metadata_files(folder)[-1])
    with pytest.raises(catalog.CatalogError):
        catalog.register_table(test_settings, "d", "again", newest)


def test_a_deleted_warehouses_folder_is_reclaimed(tmp_path):
    # create test_<hex>, load_raw, drop every table with DuckDB (reset_lake), delete the warehouse:
    # its folder still holds bytes. Then reclaim_deleted_warehouse(name, settings, apply=True)
    # leaves 0 bytes and no warehouse of that name.
```

Write the third test's body from its comment, with `create_warehouse`, `reset_lake`, `management` and `catalog.warehouse_prefixes()`.

- [ ] **Step 3: Run them and see them fail; implement**

If `test_the_catalog_refuses_to_register_a_live_tables_metadata` fails because the catalog accepts it, apply spec section 14's second guard (refuse a folder whose newest file is younger than a day, with a test), keep the test asserting what the catalog really does, and record it in spec section 19.

- [ ] **Step 4: Run the suites, lint, docs, commit**

`CLAUDE.md` (rule 9's list gets `make reclaim`; commands), `docs/operations.md` (a "Reclaiming dead folders" section: what a dead folder is, the dry run, `--apply`, what is left for removal by hand).

```bash
git commit -m "Reclaim: the folders of dropped tables and deleted warehouses, through the catalog's purge"
```

---

### Task 5: The audit's pure functions

**Files:**
- Create: `spark/jobs/audit.py`
- Test: `spark/tests/test_audit.py`

**Interfaces:**
- Produces:
  - `snapshots_to_expire(snapshots: DataFrame, cutoff: datetime, keep: int) -> DataFrame`: input columns `snapshot_id: long`, `committed_at: timestamp`; output one column `snapshot_id`. A snapshot expires when it is older than `cutoff` **and** not among the newest `keep`.
  - `files_only_expired(files: DataFrame, expire: DataFrame) -> DataFrame`: `files` has `snapshot_id`, `file_path`, `content: int` (0 data, 1 position deletes, 2 equality deletes), `file_size_in_bytes: long`, one row per file each snapshot references; output distinct `file_path`, `content`, `file_size_in_bytes` of the files that only snapshots in `expire` reference.

- [ ] **Step 1: Write the failing tests**

```python
T = lambda day: datetime(2026, 12, day)

def snaps(spark, *rows):
    return spark.createDataFrame(list(rows), "snapshot_id long, committed_at timestamp")

def ids(df):
    return sorted(r[0] for r in df.collect())


def test_old_snapshots_expire_but_never_the_newest_keep(spark):
    s = snaps(spark, (1, T(1)), (2, T(2)), (3, T(3)), (4, T(10)))
    assert ids(snapshots_to_expire(s, cutoff=T(9), keep=1)) == [1, 2, 3]
    assert ids(snapshots_to_expire(s, cutoff=T(9), keep=3)) == [1]
    assert ids(snapshots_to_expire(s, cutoff=T(9), keep=5)) == []


def test_a_recent_snapshot_stays_whatever_keep_says(spark):
    s = snaps(spark, (1, T(1)), (2, T(8)), (3, T(9)))
    assert ids(snapshots_to_expire(s, cutoff=T(5), keep=1)) == [1]


def test_the_current_snapshot_never_expires(spark):
    assert ids(snapshots_to_expire(snaps(spark, (1, T(1))), cutoff=T(9), keep=0)) == []


def test_a_table_with_no_snapshot_has_nothing_to_expire(spark):
    assert ids(snapshots_to_expire(snaps(spark), cutoff=T(9), keep=1)) == []


def test_only_files_that_no_kept_snapshot_references_are_freed(spark):
    files = spark.createDataFrame(
        [(1, "a", 0, 100), (1, "b", 0, 200), (2, "b", 0, 200), (2, "d1", 1, 10), (3, "c", 0, 300)],
        "snapshot_id long, file_path string, content int, file_size_in_bytes long")
    expire = spark.createDataFrame([(1,), (2,)], "snapshot_id long")
    assert sorted(tuple(r) for r in files_only_expired(files, expire).collect()) == [
        ("a", 0, 100), ("b", 0, 200), ("d1", 1, 10)]
    none = spark.createDataFrame([], "snapshot_id long")
    assert files_only_expired(files, none).count() == 0
```

`keep=0` still keeps the newest snapshot: Iceberg never expires a table's current snapshot.

- [ ] **Step 2: Run and see them fail**

Run: `make test-spark`
Expected: FAIL (`ModuleNotFoundError: audit`).

- [ ] **Step 3: Implement the two functions**

`snapshots_to_expire`: a window ordered by `committed_at` descending gives each snapshot its rank; keep the rows with rank above `max(keep, 1)` and `committed_at` before the cutoff. `files_only_expired`: the files of the expired snapshots, left anti joined on `file_path` with the files of the others, then distinct. Each function gets a docstring that says the rule in one sentence: the owner must be able to read it aloud.

- [ ] **Step 4: Run and pass; commit**

```bash
git add spark/jobs/audit.py spark/tests/test_audit.py
git commit -m "Maintenance audit: which snapshots expire and which files only they reference"
```

---

### Task 6: The maintenance job

Settles two open points: reading a metadata table as of a snapshot, and whether an expiry with nothing to expire writes anything.

**Files:**
- Create: `spark/jobs/maintenance.py`
- Modify: `src/mini_lakehouse/spark_runtime.py`, `Makefile`, `tests/integration/conftest.py`
- Test: `tests/integration/test_spark_maintenance.py`, `tests/unit/test_spark_runtime.py`

**Interfaces:**
- Consumes: `session.py` (Task 2), `audit.py` (Task 5), `run_spark` (Task 1).
- Produces, the job's arguments: `--apply`; `--expire-days N`, `--keep N`, `--orphan-days N`; `--older-than <ISO UTC>` and `--orphans-older-than <ISO UTC>` (each overrides its `-days`); `--allow-recent-orphans`; `--tables ns.t[,ns.t...]`.
- Produces, the job's result:

  ```json
  {"job": "maintenance", "applied": true, "cutoff": "...", "orphan_cutoff": "...",
   "tables": [{"table": "raw.ghcn_daily", "snapshots_before": 4, "snapshots_after": 1,
               "predicted_files": 6, "predicted_bytes": 12345, "predicted_paths": ["s3://..."],
               "deleted_data_files": 5, "deleted_delete_files": 1,
               "deleted_manifests": 4, "deleted_manifest_lists": 3,
               "orphans": ["s3://..."]}]}
  ```

  Without `--apply` the `deleted_*` and `snapshots_after` keys are absent and `orphans` is what a removal would take.
- Produces, in `spark_runtime.py`:
  - `maintain(settings: Settings, *, apply: bool = False, older_than: datetime | None = None, keep: int | None = None, orphans_older_than: datetime | None = None, allow_recent_orphans: bool = False, tables: Sequence[str] | None = None) -> dict`: builds the arguments from `settings` (`expire_days`, `expire_keep`, `orphan_days`) and the overrides, and calls `run_spark("maintenance.py", ..., catalogs={"lake": settings.warehouse}, writes=apply)`
  - `python -m mini_lakehouse.spark_runtime maintain [--apply] [--older-than ...] [--keep N] [--orphans-older-than ...] [--tables ...]`: prints one line per table and a total. It does **not** offer `--allow-recent-orphans`.
  - `make maintain` runs it with `$(ARGS)`
- Produces, in `tests/integration/conftest.py`: `table_files(con, table: str) -> set[str]`: every object under the table's location, listed with the table's own vended credentials (`glob` on a second connection, as `vended_probe` in `test_lakehouse.py` builds one), as `s3://` URIs.

- [ ] **Step 1: Write the failing unit tests** (`tests/unit/test_spark_runtime.py`)

```python
def test_maintain_passes_the_retention_settings_and_writes_only_when_applying(S, fake_run):
    fake_run.stdout = 'RESULT {"job": "maintenance", "tables": []}\n'
    maintain(S)
    args = fake_run.calls[-1].args[0]
    assert args[args.index("--expire-days") + 1] == "7"
    assert args[args.index("--keep") + 1] == "5"
    assert args[args.index("--orphan-days") + 1] == "3"
    assert "--apply" not in args and "--allow-recent-orphans" not in args
    with writer_lock(S):                      # a dry run takes no lock
        maintain(S)
    maintain(S, apply=True, keep=1, tables=["marts.fct_daily_weather"])
    args = fake_run.calls[-1].args[0]
    assert "--apply" in args and args[args.index("--tables") + 1] == "marts.fct_daily_weather"
    assert args[len(args) - 1 - args[::-1].index("--keep") + 1] == "1"   # the override comes last


def test_the_cli_has_no_flag_for_recent_orphans(capsys):
    with pytest.raises(SystemExit):
        spark_runtime.main(["maintain", "--allow-recent-orphans"])
```

- [ ] **Step 2: Write the failing integration tests**

One module-scoped fixture `churned` prepares the warehouse once and returns what the tests need; the tests that mutate run in file order.

```python
@pytest.fixture(scope="module")
def churned(test_settings, tmp_path_factory):
    """Fixture data after a changed year, a second dbt build and a DuckDB compaction of
    raw.ghcn_daily, plus two kinds of orphans: the files DuckDB's own expiry cut loose in
    stg_ghcn__observations, and a stray file written into fct_daily_weather's folder."""
    # purge_tables; make_source; load_raw; build; write_year(CHANGED_2025); sync_year; build;
    # compact(con, "lake.raw.ghcn_daily", force=True);
    # compact + CALL iceberg_expire_snapshots(...older_than now, retain_last => 1) on staging;
    # COPY a stray parquet into fct_daily_weather's data folder with its vended credentials.
    # Returns: rows (table -> sorted rows), snapshots (table -> ids, oldest first),
    #          files (table -> table_files), stray (its s3 URI), src, tmp root.


def test_a_dry_run_predicts_and_deletes_nothing(churned, test_settings, con):
    before = {t: table_files(con, t) for t in ALL_TABLES}
    result = maintain(test_settings, older_than=NOW(), keep=1)
    assert result["applied"] is False
    assert {t: table_files(con, t) for t in ALL_TABLES} == before
    raw = by_table(result)["raw.ghcn_daily"]
    assert raw["snapshots_before"] == 4 and raw["predicted_files"] > 0


def test_the_default_retention_expires_nothing_on_fresh_tables(churned, test_settings, con):
    heads = {t: metadata_location(test_settings, t) for t in ALL_TABLES}
    result = maintain(test_settings, apply=True)
    assert all(t["snapshots_after"] == t["snapshots_before"] and t["predicted_files"] == 0
               for t in result["tables"])
    assert {t: metadata_location(test_settings, t) for t in ALL_TABLES} == heads   # no commit at all


def test_a_recent_orphan_cutoff_is_refused_without_the_flag(churned, test_settings):
    with pytest.raises(SparkJobFailed, match="24 hours"):
        maintain(test_settings, apply=True, orphans_older_than=NOW())


def test_an_unknown_table_fails_before_anything_expires(churned, test_settings, con):
    with pytest.raises(SparkJobFailed, match="raw.no_such_table.*raw.ghcn_daily"):
        maintain(test_settings, apply=True, older_than=NOW(), keep=1,
                 tables=["raw.ghcn_daily", "raw.no_such_table"])
    assert len(snapshot_ids(con, "raw.ghcn_daily")) == 4


def test_maintenance_deletes_exactly_what_the_audit_predicted(churned, test_settings, con):
    result = maintain(test_settings, apply=True, older_than=NOW(), keep=1,
                      orphans_older_than=NOW(), allow_recent_orphans=True)
    for t in result["tables"]:
        name = t["table"]
        gone = churned.files[name] - table_files(con, name)
        data_gone = {f for f in gone if f.endswith(".parquet")} - set(t["orphans"])
        assert data_gone == set(t["predicted_paths"])
        assert t["deleted_data_files"] + t["deleted_delete_files"] == t["predicted_files"]
        assert t["snapshots_after"] == 1
    assert by_table(result)["marts.fct_daily_weather"]["orphans"] == [churned.stray]
    assert len(by_table(result)["staging.stg_ghcn__observations"]["orphans"]) > 0


def test_duckdb_reads_the_same_rows_and_only_kept_snapshots(churned, connect_fresh):
    c = connect_fresh()
    for t in ALL_TABLES:
        assert c.execute(f"SELECT * FROM lake.{t} ORDER BY ALL").fetchall() == churned.rows[t]
    old, kept = churned.snapshots["raw.ghcn_daily"][0], churned.snapshots["raw.ghcn_daily"][-1]
    assert c.execute(f"SELECT count(*) FROM lake.raw.ghcn_daily AT (VERSION => {kept})").fetchone()[0] == 11
    with pytest.raises(duckdb.Error, match="Could not find snapshot"):
        c.execute(f"SELECT count(*) FROM lake.raw.ghcn_daily AT (VERSION => {old})").fetchall()


def test_an_unchanged_pipeline_run_still_writes_nothing(churned, test_settings, connect_fresh):
    c = connect_fresh()
    heads = {t: latest_snapshot_id(c, f"lake.{t}") for t in ALL_TABLES}
    # sync 2024 and 2025 and the four reference tables from churned.src; build staging and marts
    assert {t: latest_snapshot_id(connect_fresh(), f"lake.{t}") for t in ALL_TABLES} == heads


def test_a_real_change_still_builds_after_maintenance(churned, test_settings, connect_fresh):
    # write_year(BASE[2025]); sync_year; build (asserts dbt's tests pass)
    # fct_daily_weather's 2025 rows equal test_first_build's expectation for 2025; no tombstone
```

`ALL_TABLES` is the twelve `ns.table` names; `NOW()` is the current UTC time plus 5 seconds; `by_table(result)` maps `table` to its entry; `metadata_location` reads `metadata-location` from the catalog's load-table response (`catalog.rest`). A second module-level test covers Review Focus 1:

```python
def test_a_table_that_was_never_written_is_reported_with_no_snapshot(lake, test_settings):
    lake.execute("CREATE SCHEMA lake.e")
    lake.execute("CREATE TABLE lake.e.never_written (x INTEGER)")
    result = maintain(test_settings, apply=True, older_than=NOW(), keep=1)
    assert by_table(result)["e.never_written"]["snapshots_before"] == 0
    purge_tables(test_settings)
    assert maintain(test_settings)["tables"] == []          # a warehouse with no table
```

- [ ] **Step 3: Run them and see them fail**

Run: `uv run pytest tests/unit/test_spark_runtime.py -q && uv run pytest tests/integration/test_spark_maintenance.py -m integration -q`

- [ ] **Step 4: Implement the job**

Per table, in this order: read `lake.<t>.snapshots`; `snapshots_to_expire`; build `files` by reading the `files` metadata table once per snapshot and adding the snapshot's ID as a column, then `files_only_expired`. Check first how Iceberg 1.12.0's Spark docs say to read a metadata table as of a snapshot ("Inspecting tables", time travel on metadata tables), and use spec section 14's fallback if that form fails. Then, only with `--apply`: the `expire_snapshots` call of spec section 6.4 (skipped when no snapshot expires), and the `remove_orphan_files` call with `prefix_listing => true`. Resolve `--tables` against the catalog's list before the first table is touched. Validate the orphan cutoff before the first table too: newer than 24 hours without `--allow-recent-orphans` exits with a message containing "24 hours" and the reason. With the flag, one function `remove_recent_orphans(spark, table, cutoff_ms)` makes the JVM call of spec section 6.5; its docstring says that Iceberg's procedure refuses such a cutoff, that its own error names this route, and that only tests and the practice measurement reach it. After the loop: fail if any table's deleted data plus delete files differ from `predicted_files`, printing both; then `emit_result`.

- [ ] **Step 5: Run to green; settle the open point**

If `test_the_default_retention_expires_nothing_on_fresh_tables` fails because a call with nothing to do committed, skip that call when there is nothing to do, and record it in spec section 19.

- [ ] **Step 6: Suites, lint, docs, commit**

`CLAUDE.md` (rule 9's list gets `make maintain`; commands), `docs/operations.md` (maintenance: the audit, `--apply`, the retention settings, a one-off `--keep` and `--tables`, the 24-hour refusal, exit 137), `docs/architecture.md` (who takes the lock: the runner; maintenance).

```bash
git commit -m "Spark maintenance: audit, expire snapshots, remove orphan files"
```

---

### Task 7: Maintenance in Dagster

**Files:**
- Modify: `src/mini_lakehouse/defs/maintenance.py`
- Test: `tests/unit/test_definitions.py`

**Interfaces:**
- Consumes: `maintain(settings, apply=True)` (Task 6); `LakehouseResource.settings()`.
- Produces: the op `spark_maintenance`, the job `spark_maintenance_job`, the schedule `weekly_spark_maintenance` (`0 4 * * 0`, UTC).

- [ ] **Step 1: Write the failing tests**

```python
def test_weekly_spark_maintenance_runs_an_hour_after_compaction():
    assert defs.resolve_job_def("spark_maintenance_job")
    schedule = defs.resolve_schedule_def("weekly_spark_maintenance")
    assert schedule.job_name == "spark_maintenance_job"
    assert schedule.cron_schedule == "0 4 * * 0" and schedule.execution_timezone == "UTC"


def test_the_op_applies_and_never_holds_the_lock_itself(monkeypatch, tmp_path):
    seen = {}
    def fake_maintain(settings, **kw):
        with writer_lock(settings, timeout_seconds=0.2):    # free: the op did not take it
            seen.update(kw, warehouse=settings.warehouse)
        return {"tables": []}
    monkeypatch.setattr(maintenance_defs, "maintain", fake_maintain)
    resource = LakehouseResource(warehouse="w1", lock_path=str(tmp_path / "lock"))
    assert defs.resolve_job_def("spark_maintenance_job").execute_in_process(
        resources={"lakehouse": resource}).success
    assert seen == {"apply": True, "warehouse": "w1"}
```

- [ ] **Step 2: Run and see them fail; implement; run to green**

The op logs one line per table from the result. Its docstring: the runner takes the writer lock, so the op must not (rule 4).

- [ ] **Step 3: Docs and commit**

`docs/architecture.md` (the Dagster tables), `docs/operations.md` ("Daily operation": the new schedule, and that switching it on is the go for expiry on `lakehouse` under the retention settings: time travel past them is given up for good).

```bash
git commit -m "Dagster: weekly Spark maintenance, one hour after compaction"
```

---

### Task 8: The batch job's pure functions

**Files:**
- Create: `spark/jobs/weather.py`
- Test: `spark/tests/test_weather.py`

**Interfaces:**
- Produces (all take and return DataFrames; RAW's column names as in `docs/architecture.md`):
  - `ELEMENTS = ("TMAX", "TMIN", "PRCP", "SNOW", "SNWD")`
  - `valid_observations(raw) -> DataFrame`: rows with `_deleted_at` null, `q_flag` null and `element` in `ELEMENTS`
  - `station_days(obs) -> DataFrame`: `station_id`, `obs_date`, `tmax_c`, `tmin_c`, `prcp_mm` (each `decimal(18,1)`, the value divided by 10), `snow_mm` (`int`); one row per station-day that has any valid observation
  - `station_months(days) -> DataFrame`: `station_id`, `month_start: date`, `avg_tmax_c`, `avg_tmin_c`, `total_prcp_mm` (`double`), `total_snow_mm` (`int`), `days_with_tmax`, `days_with_tmin`, `days_with_prcp`, `days_with_snow` (`int`)
  - `station_normals(months, first_year: int, last_year: int) -> DataFrame`: `station_id`, `month: int`, `normal_tmax_c`, `normal_tmin_c`, `normal_prcp_mm` (`double`), `years_with_tmax`, `years_with_tmin`, `years_with_prcp` (`int`)
  - `changes(new, current, keys: list[str]) -> DataFrame`: `new`'s columns plus `_gone: boolean`; rows of `new` that `current` does not hold exactly (`_gone` false), and one row per key that only `current` holds (`_gone` true, other columns NULL)

- [ ] **Step 1: Write the failing tests**

The fixture rows are the project's own (`tests/support/ghcn_fixture.py`, `BASE`), so the expected values are the ones `test_dbt_marts.py::test_first_build` asserts.

```python
A, B = "ACW00011604", "AE000041196"
RAW = "station_id string, obs_date date, element string, data_value long, q_flag string, _deleted_at timestamp"

def raw(spark, *rows):
    return spark.createDataFrame([(s, date.fromisoformat(d), e, v, q, x) for s, d, e, v, q, x in rows], RAW)

BASE_ROWS = [
    (A, "2024-01-01", "TMAX", 289, None, None), (A, "2024-01-01", "TMIN", 233, None, None),
    (A, "2024-01-01", "PRCP", 12, None, None), (A, "2024-01-02", "TMAX", 291, None, None),
    (B, "2024-01-01", "TMAX", 250, None, None), (B, "2024-01-01", "TMIN", 999, "G", None),
    (A, "2025-01-01", "TMAX", 300, None, None), (B, "2025-01-01", "PRCP", 0, None, None),
    (B, "2025-01-01", "SNOW", 5, None, None), (B, "2025-01-02", "TAVG", 200, None, None),
]


def test_valid_observations_drop_flagged_withdrawn_and_other_elements(spark):
    rows = BASE_ROWS + [(A, "2024-01-03", "TMAX", 1, None, datetime(2026, 1, 1))]
    kept = valid_observations(raw(spark, *rows))
    assert kept.count() == 8                     # not B's flagged TMIN, the TAVG, the withdrawn row


def test_station_days_match_the_daily_fact(spark):
    days = station_days(valid_observations(raw(spark, *BASE_ROWS)))
    got = sorted((r.station_id, r.obs_date.isoformat(), r.tmax_c, r.tmin_c, r.prcp_mm, r.snow_mm)
                 for r in days.collect())
    D = Decimal
    assert got == [
        (A, "2024-01-01", D("28.9"), D("23.3"), D("1.2"), None),
        (A, "2024-01-02", D("29.1"), None, None, None),
        (A, "2025-01-01", D("30.0"), None, None, None),
        (B, "2024-01-01", D("25.0"), None, None, None),
        (B, "2025-01-01", None, None, D("0.0"), 5),
    ]


def test_a_day_with_only_snow_depth_is_still_a_station_day(spark):
    days = station_days(valid_observations(raw(spark, (A, "2024-02-01", "SNWD", 30, None, None))))
    assert [(r.tmax_c, r.snow_mm) for r in days.collect()] == [(None, None)]


def test_station_months_match_the_month_fact(spark):
    months = station_months(station_days(valid_observations(raw(spark, *BASE_ROWS))))
    row = months.where(f"station_id = '{A}' and month_start = date '2024-01-01'").first()
    assert (row.avg_tmax_c, row.avg_tmin_c, row.total_prcp_mm, row.days_with_tmax) == approx((29.0, 23.3, 1.2, 2))
    snow = months.where(f"station_id = '{B}' and month_start = date '2025-01-01'").first()
    assert (snow.total_snow_mm, snow.days_with_snow) == (5, 1)
    assert months.count() == 4


def test_a_month_without_a_measure_has_a_null_average_and_a_zero_count(spark):
    months = station_months(station_days(valid_observations(raw(spark, *BASE_ROWS))))
    row = months.where(f"station_id = '{B}' and month_start = date '2025-01-01'").first()
    assert row.avg_tmax_c is None and row.days_with_tmax == 0 and row.avg_tmin_c is None


def test_normals_average_each_calendar_month_over_the_period(spark):
    months = spark.createDataFrame(
        [(A, date(2024, 1, 1), 10.0, None, 5.0), (A, date(2025, 1, 1), 20.0, 2.0, 7.0),
         (A, date(2026, 1, 1), 99.0, 9.0, 9.0), (A, date(2025, 2, 1), 4.0, 1.0, 0.0)],
        "station_id string, month_start date, avg_tmax_c double, avg_tmin_c double, total_prcp_mm double")
    got = {r.month: r for r in station_normals(months, 2024, 2025).collect()}
    jan = got[1]
    assert (jan.normal_tmax_c, jan.normal_tmin_c, jan.normal_prcp_mm) == approx((15.0, 2.0, 6.0))
    assert (jan.years_with_tmax, jan.years_with_tmin, jan.years_with_prcp) == (2, 1, 2)
    assert got[2].years_with_tmax == 1 and len(got) == 2          # 2026 is outside the period


def test_changes_are_the_new_the_changed_and_the_gone(spark):
    schema = "k string, v double"
    current = spark.createDataFrame([("same", 1.0), ("changed", 2.0), ("gone", 3.0), ("null", None)], schema)
    new = spark.createDataFrame([("same", 1.0), ("changed", 2.5), ("new", 4.0), ("null", None)], schema)
    got = sorted((r.k, r.v, r._gone) for r in changes(new, current, ["k"]).collect())
    assert got == [("changed", 2.5, False), ("gone", None, True), ("new", 4.0, False)]
    assert changes(current, current, ["k"]).count() == 0
```

- [ ] **Step 2: Run and see them fail; implement; run to green**

Run: `make test-spark`

Averages are `sum(decimal)` cast to double, divided by the count; `total_prcp_mm` is the decimal sum cast to double. Summing exact decimals is what makes an unchanged rerun produce identical doubles; say so in `station_months`' docstring, with a pointer to the same comment in `fct_station_month.sql`. `changes` treats two NULLs as equal.

- [ ] **Step 3: Commit**

```bash
git add spark/jobs/weather.py spark/tests/test_weather.py
git commit -m "Climate job: station-days, station-months, normals and the change set, as DataFrame functions"
```

---

### Task 9: The batch job and the cross-check

Settles the open points on `MERGE` and on an empty change set.

**Files:**
- Create: `spark/jobs/climate.py`, `src/mini_lakehouse/climate_check.py`
- Modify: `src/mini_lakehouse/spark_runtime.py`, `Makefile`
- Test: `tests/integration/test_spark_climate.py`, `tests/unit/test_spark_runtime.py`

**Interfaces:**
- Consumes: `weather.py` (Task 8), `session.py`, `run_spark`.
- Produces, the job: catalogs `source` (read) and `lake` (written); arguments `--namespace NAME` (default `climate`), `--normal-first YEAR`, `--normal-last YEAR`, `--months-only`. Tables `lake.<namespace>.station_month` (partitioned by the year of `month_start`) and `lake.<namespace>.station_normal`. Result:

  ```json
  {"job": "climate", "source_rows": 10,
   "tables": {"station_month": {"created": true, "rows": 4, "inserted": 4, "updated": 0, "deleted": 0, "snapshot_id": 123},
              "station_normal": {"created": true, "rows": 3, "inserted": 3, "updated": 0, "deleted": 0, "snapshot_id": 456}}}
  ```

  `snapshot_id` is `null` when nothing was written. `source_rows` comes from the source table's current snapshot summary (`total-records`), not from a scan. With `--months-only` there is no `station_normal` entry.
- Produces, in `spark_runtime.py`: `climate(settings: Settings, *, source: str | None = None, target: str | None = None, namespace: str = "climate", normal_period: tuple[int, int] = (1991, 2020), months_only: bool = False) -> dict` (`source` and `target` default to `settings.climate_source` and `settings.climate_warehouse`; `run_spark("climate.py", ..., catalogs={"lake": target, "source": source}, read_only=("source",), writes=True)`); the CLI `python -m mini_lakehouse.spark_runtime climate`; `make climate`.
- Produces, in `climate_check.py`:
  - `differing_station_months(con: duckdb.DuckDBPyConnection, spark_table: str, dbt_table: str, rel_tol: float = 1e-9) -> int`: the station-months that are in one table only, or whose four counts or `total_snow_mm` differ, or whose `avg_tmax_c`, `avg_tmin_c` or `total_prcp_mm` differ by more than `rel_tol` relative (NULL equals NULL)
  - `main`: runs `climate(settings, source="lakehouse", namespace="climate_check", months_only=True)`, attaches `settings.climate_warehouse` to a `connect(settings)` connection as a second catalog with the same `ATTACH` options `lakehouse.connect` uses, compares it with `lake.marts.fct_station_month`, prints the station-months compared and the number that differ, and exits 1 if any differ; `make climate-check`.

- [ ] **Step 1: Write the failing unit test**

```python
def test_climate_reads_the_source_and_writes_the_target_under_the_lock(S, fake_run):
    fake_run.stdout = 'RESULT {"job": "climate"}\n'
    climate(S)
    args = " ".join(fake_run.calls[-1].args[0])
    assert "spark.sql.catalog.source.warehouse=lakehouse_full" in args
    assert "spark.sql.catalog.source.rest-metrics-reporting-enabled=false" in args
    assert "spark.sql.catalog.lake.warehouse=lakehouse_climate" in args
    assert "--normal-first 1991 --normal-last 2020" in args
    with pytest.raises(ReadOnlyWarehouse):
        climate(S, target="lakehouse_full")
```

- [ ] **Step 2: Write the failing integration tests**

```python
MONTH, NORMAL = "lake.climate.station_month", "lake.climate.station_normal"

@pytest.fixture
def built(lake, src, test_settings):
    load_raw(lake, src)
    build(test_settings, "staging", "marts")
    return lambda **kw: climate(test_settings, source=test_settings.warehouse,
                                target=test_settings.warehouse, normal_period=(2024, 2025), **kw)


def test_station_month_equals_dbts_month_fact(built, connect_fresh):
    result = built()
    assert result["tables"]["station_month"] == {"created": True, "rows": 4, "inserted": 4,
        "updated": 0, "deleted": 0, "snapshot_id": ANY_INT}
    c = connect_fresh()
    assert differing_station_months(c, MONTH, "lake.marts.fct_station_month") == 0
    assert c.execute(f"SELECT count(*) FROM {NORMAL}").fetchone() == (2,)   # January, for A and for B


def test_an_unchanged_rerun_writes_no_snapshot(built, connect_fresh):
    built()
    heads = [latest_snapshot_id(connect_fresh(), t) for t in (MONTH, NORMAL)]
    again = built()
    assert again["tables"]["station_month"]["snapshot_id"] is None
    assert again["tables"]["station_normal"]["snapshot_id"] is None
    assert [latest_snapshot_id(connect_fresh(), t) for t in (MONTH, NORMAL)] == heads


def test_a_changed_year_is_followed_row_by_row(built, lake, src, test_settings, tmp_path, connect_fresh):
    built()
    write_year(tmp_path, 2025, CHANGED_2025)        # A's TMAX corrected and a new day; B's month gone
    sync_year(lake, src, 2025)
    build(test_settings, "staging", "marts")
    result = built()["tables"]["station_month"]
    assert (result["inserted"], result["updated"], result["deleted"]) == (0, 1, 1)
    assert differing_station_months(connect_fresh(), MONTH, "lake.marts.fct_station_month") == 0


def test_months_only_into_another_namespace(built, connect_fresh):
    result = built(namespace="climate_check", months_only=True)
    assert list(result["tables"]) == ["station_month"]
    assert connect_fresh().execute("SELECT count(*) FROM lake.climate_check.station_month").fetchone() == (4,)


def test_a_source_without_raw_fails_and_writes_nothing(lake, test_settings):
    with pytest.raises(SparkJobFailed, match="source.raw.ghcn_daily"):
        climate(test_settings, source=test_settings.warehouse, target=test_settings.warehouse)
    assert "climate" not in catalog.namespaces(test_settings)


def test_the_comparison_notices_a_difference(built, lake, connect_fresh):
    built()
    lake.execute(f"UPDATE {MONTH} SET days_with_tmax = days_with_tmax + 1 WHERE station_id = '{A}' AND month_start = DATE '2024-01-01'")
    lake.execute(f"DELETE FROM {MONTH} WHERE station_id = '{B}' AND month_start = DATE '2025-01-01'")
    assert differing_station_months(connect_fresh(), MONTH, "lake.marts.fct_station_month") == 2
```

The expected numbers come from the fixture: `BASE` gives four station-months (A and B, January
2024 and 2025) and so two normals for 2024 to 2025; `CHANGED_2025` changes A's January 2025 and
leaves B's without a valid observation.

- [ ] **Step 3: Run them and see them fail; implement**

The job: check that `source.raw.ghcn_daily` exists (else exit with a message naming it, before any write); compute the months; `write_changes(spark, new, table, keys, partition_by=None) -> dict`, one function used for both tables:
- the table does not exist: create it from `new` with the DataFrame writer (`writeTo(...).partitionedBy(F.years("month_start")).create()` for `station_month`), and report every row as inserted;
- it exists: `changes(new, spark.table(table), keys)`, persisted to disk so the scan runs once; count the three kinds; with none, write nothing and report `snapshot_id` null; otherwise one `MERGE` with `WHEN MATCHED AND s._gone THEN DELETE`, `WHEN MATCHED THEN UPDATE`, `WHEN NOT MATCHED AND NOT s._gone THEN INSERT`, naming the columns.

`station_normal` is computed from the table just written, not from a second scan of RAW. Each step of `main` is one named call, so the script reads top to bottom as the job's description.

- [ ] **Step 4: Run to green, then the whole suites and lint**

Run: `make test && make test-spark && make test-integration && make lint`

- [ ] **Step 5: Docs and commit**

`CLAUDE.md` (rule 9: `make climate` and `make climate-check` write to `lakehouse_climate`; commands), `docs/architecture.md` (the warehouses table gets `lakehouse_climate`; a section on the batch job and why it needs no tombstones), `docs/operations.md` (running it; the settings). Spec section 19: the open points settled here.

```bash
git commit -m "Climate job: station_month and station_normal, merged so a rerun writes nothing; the cross-check"
```

---

### Task 10: CI

**Files:**
- Modify: `.github/workflows/ci.yml`, `docs/development.md`

- [ ] **Step 1: Measure locally**

Run, each under `/usr/bin/time -v`: `make spark-image` after `docker rmi mini-lakehouse-spark` (run the `rmi` as its own command), `make test-spark`, `make test-integration`. Note the times and the number of Spark runs the integration suite makes. If the Spark integration tests take more than about 6 minutes, reduce the number of Spark runs by sharing fixtures before touching CI.

- [ ] **Step 2: Add to the integration job**

After `make up`: `make spark-image`, `make test-spark`, then `make test-integration` as before. Keep `GHCN_SOURCE_ROOT: /nonexistent` and the 20-minute timeout. Check any action or option not already in the file before using it.

- [ ] **Step 3: Ask the owner before pushing**

Pushing was not part of his go for commits. Ask him to approve `git push -u origin spark-second-engine`. After the push, watch the run with `gh run watch`; read the integration job's duration.

- [ ] **Step 4: If the job comes near 20 minutes**

Move the three Spark steps and the Spark integration modules to a job of their own (same setup steps), and say so in `docs/development.md`.

- [ ] **Step 5: Docs and commit**

`docs/development.md` ("CI"). The measured times go into `docs/measurements.md` in Task 11.

```bash
git commit -m "CI: build the Spark image and run the Spark tests"
```

---

### Task 11: Measurements on real data

Everything here is recorded in `docs/measurements.md`, in a new dated section, with the command and the machine's state (free memory and swap at the start). This task reads NOAA and writes to `practice` and `lakehouse_climate`, never to `lakehouse` or `lakehouse_full`. One Spark container at a time.

**Files:**
- Modify: `docs/measurements.md`, `src/mini_lakehouse/settings.py` (only if the memory defaults change)

- [ ] **Step 1: Sampling**

Sample every 10 s into a file under `.tmp/`: `MemAvailable` and swap from `/proc/meminfo`, and `docker stats --no-stream` for the `spark` and `seaweedfs` containers. Storage is measured as in `docs/measurements.md`'s first section: `fs.du` of a folder for logical bytes, `du -sb /data` in the SeaweedFS container for disk bytes.

- [ ] **Step 2: The practice warehouse**

`make warehouse NAME=practice`; then the three `dg launch` commands of `make load` with `LAKEHOUSE_WAREHOUSE=practice` and `DAGSTER_HOME=$PWD/.dagster_homes/practice` (prepared as the Makefile's `PREPARE_HOME` does); then `env LAKEHOUSE_WAREHOUSE=practice make compact ARGS=--all`. Record logical and disk bytes.

- [ ] **Step 3: Maintenance on `practice`**

1. `env LAKEHOUSE_WAREHOUSE=practice make maintain ARGS="--older-than <now> --keep 1"`: the audit's prediction, per table.
2. The same with `--apply`, through a short Python call to `maintain(..., allow_recent_orphans=True, orphans_older_than=<now>)`, since the CLI has no such flag. Record the run's time, the container's peak memory, the deleted counts, and logical and disk bytes afterwards. Label it as the largest possible effect: a cutoff of now and one snapshot kept.
3. Check with DuckDB that every table reads and that `env LAKEHOUSE_WAREHOUSE=practice ... dg launch` of the three steps again writes no snapshot.

- [ ] **Step 4: The vacuum (the owner runs it)**

Stop and give the owner: the command (`volume.vacuum` in `weed shell`, with the threshold and the collection, after reading `volume.vacuum -h`), what it does (spec section 6.7), and the checks before and after: `SELECT count(*)` on `lakehouse_full.raw.ghcn_daily` (3,260,473,317) and `fs.du /buckets/lakehouse/lakehouse_full` (10,005,962,245). Record disk bytes after it. If he declines, record that disk bytes were not reclaimed and why.

- [ ] **Step 5: Drop `practice`**

`purge_tables` on `practice`, delete the warehouse, record logical and disk bytes; a second vacuum is again his to run.

- [ ] **Step 6: The batch job**

`make warehouse NAME=lakehouse_climate`, then `make climate` under `/usr/bin/time -v` with the sampling on. Record: source rows, rows of each table, time, the container's peak memory, the data files written per table (`iceberg_files`), and whether the run crossed an hour. If it is killed (exit 137), record that, raise `LAKEHOUSE_SPARK_MEMORY` or lower `LAKEHOUSE_SPARK_CORES`, and record each attempt; then set the defaults in `settings.py` to the values that passed, with the measurement in the comment. Run `make climate` again unchanged: its time, and that both tables keep their snapshot. Check with `fs.du` that `lakehouse_full`'s folder is still 10,005,962,245 bytes.

- [ ] **Step 7: The same aggregation in DuckDB**

One documented command: DuckDB (`connect` with `LAKEHOUSE_WAREHOUSE=lakehouse_full`, 3 GB, 4 threads) computes the same `station_month` and `station_normal` as SQL and writes them to Parquet files under `.tmp/`. Record time, the largest process and the spill. Compare row counts with Spark's tables.

- [ ] **Step 8: The real-data cross-check**

`make climate-check`: record the station-months compared and the number that differ. A difference is a finding: investigate it with `superpowers:systematic-debugging` before writing any number down.

- [ ] **Step 9: The suites and CI**

Unit, in-image and integration test counts and times on this machine; the CI jobs' durations from the run of Task 10.

- [ ] **Step 10: Commit**

```bash
git commit -m "Measurements: maintenance on a practice warehouse, the climate job, both engines, the suites"
```

---

### Task 12: Documentation

Every claim gets a test name or a link to a section of `docs/measurements.md`. No number from memory.

**Files:**
- Modify: `README.md`, `docs/architecture.md`, `docs/operations.md`, `docs/development.md`, `docs/postponed.md`, `docs/README.md`, `CLAUDE.md`, the spec (section 19 and its status line)

- [ ] **Step 1: `README.md`**, as spec section 17 lists: the diagram and the compute line; a section "What Spark does here, and what it does not"; "Known limitations" rewritten around what now shrinks and what does not (spec section 8.4), with `lakehouse`'s own state and what the default retention frees there and when; the decisions table (maintenance, the reclaim, the batch job, both engines measured on it); the commands; the tests and CI numbers.
- [ ] **Step 2: The guides.** Read each guide whole and make it true: `architecture.md` ("Compaction and storage growth" becomes what grows, what is freed and by whom; DuckDB's drop asks for no purge), `operations.md` ("Storage": what is safe, the vacuum, troubleshooting for exit 137, the 24-hour refusal and the listing error), `development.md` (layout, the three test runners, upgrading Spark and Iceberg together with the two checksums).
- [ ] **Step 3: `docs/postponed.md`**, as spec section 17 lists: five entries updated, five added. Each new entry carries what is known and whether it was run or read.
- [ ] **Step 4: `CLAUDE.md` and `docs/README.md`.** The "What this is" paragraph, the hard rules, the commands, the map, the version constraints; the spec and this plan in the documents table.
- [ ] **Step 5: Check every link and every number.** For each number in the changed docs, find it in `docs/measurements.md`. Run `make lint` and all three suites once more.
- [ ] **Step 6: Commit**

```bash
git commit -m "Docs: Spark as the maintenance engine, the climate job, what shrinks and what does not"
```

---

### Task 13: Exercises

**Files:**
- Modify: `EXERCISES.md`

- [ ] **Step 1: Report first.** List for the owner every existing exercise whose text or check this work changed (the opening's "nothing in this stack frees storage"; the closing section, which can now leave no files; anything Task 12 found), with the proposed new wording. Change those only with his answer.
- [ ] **Step 2: Rewrite exercise 8 and add the new ones,** from spec section 17's candidates. For the exercise on the job's plan, settle spec section 14's open point: the Spark UI on a loopback port for one run (`docker compose run -p`), or `explain()` output printed by the job. Each has commands that run in the practice warehouse, a **Check** with an exact expected result, and a **Think**. Run every command and every check before writing its expected result down.
- [ ] **Step 3: Commit**

```bash
git commit -m "Exercises: predict what expiry frees; run and change the Spark jobs"
```

---

### Task 14: The steps on `lakehouse`, each on the owner's go

Nothing here runs without his explicit go at that moment (spec section 15). One go does not cover the other step.

**Files:**
- Modify: `docs/measurements.md`, `README.md`, `EXERCISES.md` (exercise 7, with his answer)

- [ ] **Step 1: Show the audit.** `make maintain ARGS="--keep 1 --older-than <now> --tables marts.fct_daily_weather,staging.stg_ghcn__observations"` (a dry run). Expected: two files, 839,567,050 bytes. If it says anything else, stop and tell him.
- [ ] **Step 2: Ask.** Say what it gives up (the pre-compaction snapshot of each table, for good) and that exercise 7's check breaks. On his go: record logical and disk bytes, run the same with `--apply`, record them again, check with DuckDB that every table reads and that both tables have one snapshot.
- [ ] **Step 3: Show the reclaim's dry run.** `make reclaim` (expected: 11 folders, 1,165,213,657 bytes) and `make reclaim ARGS=--list-deleted`.
- [ ] **Step 4: Ask.** On his go: `make reclaim ARGS=--apply`, then the deleted warehouses' folders he names; record bytes before and after. The vacuum is his to run.
- [ ] **Step 5: Record and commit.** A dated section in `docs/measurements.md`; the README's statement of `lakehouse`'s state (or, if he said no, that it was measured on a copy only); exercise 7.

```bash
git commit -m "lakehouse: the one-off expiry and the reclaim, measured"
```
