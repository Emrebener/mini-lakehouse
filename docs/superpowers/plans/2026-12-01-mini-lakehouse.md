# Mini Lakehouse Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the first version of a self-hosted lakehouse on NOAA GHCN-Daily: Iceberg tables in SeaweedFS behind a Lakekeeper catalog, loaded by a row-level sync in DuckDB, modelled with dbt, orchestrated by Dagster, with tests and CI.

**Architecture:** Compose runs Postgres, Lakekeeper and SeaweedFS. On the host, a Python package computes a change set per source slice and applies it to RAW in one commit; dbt incremental merges build STAGING and MARTS on the same DuckDB version; Dagster wires both into one asset graph. Engines hold no storage key: the catalog vends short-lived, table-scoped credentials.

**Tech Stack:** Python 3.13, uv, DuckDB 2.0.1 (httpfs + iceberg extensions), dbt-oss 2.0.11, Dagster 1.13.31 + dagster-dbt 0.29.31, Lakekeeper 0.15.1, SeaweedFS 4.36, Postgres 17, Docker Compose, pytest, ruff, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-11-30-mini-lakehouse-design.md`. Read it before any task. Section 6 lists what is verified; section 15 lists what was verified while writing this plan.

**Reference material (read-only, never imported or built on):**
- `spike/`: working snippets. `compose.yaml`, `00_setup.sh`, `01_bootstrap.sh` (services), `lakecon.py` (attach), `06_scope_probe.py` (credential scope), `07_ingest_probe.py` (merge), `drivers/manifests/duckdb.toml` (driver manifest), `dbt/` (catalogs, profiles, models).
- `~/Projeler/weather-pipeline`: `pyproject.toml` (`[tool.dg]` layout), `src/weather_pipeline/defs/` and `dbt_project.py` (Dagster + dbt wiring), `tests/` (test style), `.dagster_home/dagster.yaml`, `dbt_project/macros/generate_schema_name.sql`, `dbt_project/tests/generic/is_between.sql`.

## Global Constraints

- Work on the branch `first-version`, not `main`. Commit after every task and push; the repository is private (`Emrebener/mini-lakehouse`) and pushing during the build is approved. End every commit message with the session attribution line the harness provides.
- Pins: `duckdb==2.0.1`, `dbt-oss==2.0.11`, `dagster==1.13.31`, `dagster-dbt==0.29.31`, Python `>=3.13,<3.14`. Images: `quay.io/lakekeeper/catalog:v0.15.1`, `chrislusf/seaweedfs:4.36`, `postgres:17`.
- Never install `dbt-core`, `dbt` or any dbt adapter package: they collide with `dbt-oss`.
- dbt always runs with `ADBC_DRIVER_PATH` pointing at the project's driver manifest, `DBT_SEND_ANONYMOUS_USAGE_STATS=false` and `DBT_DISABLE_VERSION_CHECK=true`. Do not use the `dbc` tool.
- No client code or config contains a storage key. Only Lakekeeper's warehouse credential does.
- Published ports bind to `127.0.0.1` and `[::1]` only. No privileged containers.
- No `CREATE OR REPLACE` on Iceberg tables or views (unsupported). No dbt `table` or `view` models. No `persist_docs`, no `grants`.
- In `dbt_project.yml` and `catalogs.yml`, anything that varies comes from `env_var`, never `var`.
- Every write to the lakehouse happens under `writer_lock` (Task 3).
- `spike/` and `.env` are never committed. Deletions are separate, visible commands that name what they delete.
- Unit tests need no services and no network. Integration tests carry `@pytest.mark.integration`, need the Compose services, and never read from NOAA.
- TDD: write the test, watch it fail, implement, watch it pass, commit.
- Before using any CLI flag, config key or action version not shown in this plan or the spec, check `--help` or the docs. Do not guess.

## Review Focus

Conditions the spec implies but does not spell out as tests. Each is pinned by a test in the task named.

1. **A year with no source files** (a typo or a future year): the sync raises `SourceError` naming the year and writes nothing. Task 5.
2. **Source rows outside the scope** (a date from another year inside a year's files): `SourceError`, nothing written. Without this the row would be inserted again on every run. Task 5.
3. **Two writers at once** (`dg launch` while a dbt build runs): the second waits on the lock, or fails with a clear timeout; it never interleaves. Task 3.
4. **Services down:** `connect` raises `LakehouseUnavailable` that names the catalog URI and says to run `make up`. Task 3.
5. **Setup run a second time:** existing secrets in `.env` are kept. Regenerating them would lock Lakekeeper out of its own stored credentials. Task 2.

---

## File Structure

```
compose.yaml                          services (Task 2)
Makefile                              setup, up, down, lint, test, test-integration, dev, load, backfill, compact, full-refresh
pyproject.toml, .python-version, .env.example, .gitignore
scripts/setup_env.sh                  writes .env once (Task 2)
scripts/setup_driver.py               downloads libduckdb, writes the driver manifest (Task 7)
src/mini_lakehouse/
  settings.py                         Settings.from_env (Task 1)
  lakehouse.py                        connect, writer_lock, latest_snapshot_id (Task 3)
  source.py                           GhcnSource: paths and SELECTs over NOAA's files (Task 4)
  changes.py                          validate_source, compute_changes (Task 5)
  tables.py                           TableSpec, the four RAW specs, ensure_table (Task 6)
  sync.py                             sync_table (Task 6)
  dbt_runtime.py                      check_driver, dbt_env, run_dbt (Task 7)
  maintenance.py                      compact (Task 11)
  dbt_project.py, definitions.py      Dagster entry points (Task 10)
  defs/resources.py, ingestion.py, dbt.py, automation.py, maintenance.py   (Tasks 10, 11)
dbt_project/                          dbt_project.yml, profiles.yml, catalogs.yml, macros/, seeds/, models/, tests/generic/ (Tasks 7-9)
.dagster_home/dagster.yaml            run concurrency (Task 10)
tests/support/ghcn_fixture.py         builds a NOAA-layout source in a temp folder (Task 4)
tests/fixtures/ghcn/                  trimmed real reference files (Task 4)
tests/unit/, tests/integration/       one test module per source module
.github/workflows/ci.yml              unit job (Task 1), integration job (Task 12)
README.md, EXERCISES.md, CLAUDE.md    (Task 14)
```

---

### Task 1: Project scaffold, settings and the unit CI job

**Files:**
- Create: `pyproject.toml`, `.python-version`, `Makefile`, `src/mini_lakehouse/__init__.py`, `src/mini_lakehouse/settings.py`, `tests/__init__.py`, `tests/unit/test_settings.py`, `.github/workflows/ci.yml`
- Modify: `.gitignore`

**Interfaces:**
- Produces: `Settings` (frozen dataclass) with `catalog_uri: str`, `warehouse: str`, `source_root: str`, `memory_limit: str`, `threads: int`, `lock_path: Path`, `max_delete_share: float`, and `Settings.from_env() -> Settings`. Environment names and defaults: `LAKEHOUSE_CATALOG_URI` = `http://localhost:8181/catalog`, `LAKEHOUSE_WAREHOUSE` = `lakehouse`, `GHCN_SOURCE_ROOT` = `s3://noaa-ghcn-pds`, `LAKEHOUSE_MEMORY_LIMIT` = `3GB`, `LAKEHOUSE_THREADS` = `6`, `LAKEHOUSE_LOCK_PATH` = `<repo root>/.lakehouse.lock`, `LAKEHOUSE_MAX_DELETE_SHARE` = `0.05`.
- Produces: `REPO_ROOT: Path` in `settings.py`.

- [ ] **Step 1: Create the branch and the project files**

`git switch -c first-version`. Write `pyproject.toml` with the pins from Global Constraints, a `dev` dependency group (`dagster-dg-cli`, `dagster-webserver`, `pytest`, `ruff`), and the build-system and `[tool.dg]` sections copied from `weather-pipeline/pyproject.toml` with `root_module = "mini_lakehouse"`. Add:

```toml
[tool.pytest.ini_options]
markers = ["integration: needs the Compose services"]
addopts = "-m 'not integration'"

[tool.ruff]
line-length = 100
```

`.python-version` is `3.13`. Extend `.gitignore` with `.drivers/`, `.lakehouse.lock`, `.dagster_home/*` except `dagster.yaml`, `dbt_project/target/`, `dbt_project/logs/`, `.dg/`, `.ruff_cache/`, `.pytest_cache/`. Run `uv sync`.

- [ ] **Step 2: Write the failing test** in `tests/unit/test_settings.py`

```python
ENV = ["LAKEHOUSE_CATALOG_URI", "LAKEHOUSE_WAREHOUSE", "GHCN_SOURCE_ROOT", "LAKEHOUSE_MEMORY_LIMIT",
       "LAKEHOUSE_THREADS", "LAKEHOUSE_LOCK_PATH", "LAKEHOUSE_MAX_DELETE_SHARE"]

def test_defaults(monkeypatch):
    for name in ENV:
        monkeypatch.delenv(name, raising=False)
    s = Settings.from_env()
    assert s.catalog_uri == "http://localhost:8181/catalog"
    assert s.warehouse == "lakehouse"
    assert s.source_root == "s3://noaa-ghcn-pds"
    assert (s.memory_limit, s.threads, s.max_delete_share) == ("3GB", 6, 0.05)
    assert s.lock_path == REPO_ROOT / ".lakehouse.lock"

def test_environment_overrides(monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_WAREHOUSE", "test_ab12")
    monkeypatch.setenv("LAKEHOUSE_THREADS", "2")
    monkeypatch.setenv("LAKEHOUSE_MAX_DELETE_SHARE", "1")
    s = Settings.from_env()
    assert (s.warehouse, s.threads, s.max_delete_share) == ("test_ab12", 2, 1.0)
```

- [ ] **Step 3: Run it.** `uv run pytest tests/unit/test_settings.py -v`. Expected: FAIL, `Settings` cannot be imported.
- [ ] **Step 4: Implement `Settings` and `REPO_ROOT`** in `src/mini_lakehouse/settings.py`.
- [ ] **Step 5: Run it.** Expected: 2 passed. Then `uv run ruff check . && uv run ruff format --check .`: clean.
- [ ] **Step 6: Makefile and CI.** Makefile targets `lint` (both ruff commands) and `test` (`uv run pytest`). `.github/workflows/ci.yml` with one job `unit` on `ubuntu-latest`, triggered on every push: checkout, install uv with the official `astral-sh/setup-uv` action, `uv sync`, `make lint`, `make test`. Look up the current major versions of both actions in their READMEs.
- [ ] **Step 7: Commit, push, and watch CI.**

```bash
git add -A && git commit -m "Scaffold the project with settings, ruff and a unit CI job"
git push -u origin first-version
gh run watch --exit-status
```

Expected: the run finishes green.

---

### Task 2: Services in Docker Compose

**Files:**
- Create: `compose.yaml`, `scripts/setup_env.sh`, `.env.example`, `tests/integration/__init__.py`, `tests/integration/conftest.py`, `tests/integration/test_services.py`, `tests/unit/test_setup_env.py`
- Modify: `Makefile`

**Interfaces:**
- Produces: `make setup` (writes `.env`, runs `uv sync`), `make up` (`docker compose up -d --wait`, then leaves a bootstrapped catalog with a warehouse named `lakehouse`), `make down` (`docker compose down`, volumes kept).
- Produces: `.env` keys `POSTGRES_PASSWORD`, `LAKEKEEPER_PG_ENCRYPTION_KEY`, `SEAWEED_ACCESS_KEY`, `SEAWEED_SECRET_KEY`, `SEAWEED_STS_SIGNING_KEY`. `scripts/setup_env.sh` writes to `${ENV_FILE:-.env}`.
- Produces: in `tests/integration/conftest.py`, `management(path: str, method: str = "GET", body: dict | None = None) -> dict | None`, a small helper over `urllib` against `http://127.0.0.1:8181`, and `store_credentials() -> tuple[str, str]` read from `.env`.

Service facts (spec 6.3 and 7.1; `spike/compose.yaml` and `spike/01_bootstrap.sh` hold working versions):
- Services `db`, `lakekeeper-migrate`, `lakekeeper`, `seaweedfs`, and one-shot `lakekeeper-setup`.
- `seaweedfs` command: `mini -dir=/data -bucket=lakehouse -ip.bind=0.0.0.0 -s3.config=<iam> -s3.iam.config=<iam> -s3.port.iceberg=0`, network alias `seaweedfs.localhost`, port 8333. Its IAM file has the structure of `spike/seaweedfs/iam.json`, with the key pair and signing key from `.env`. The file must not be committed with secrets in it.
- Warehouse body: name `lakehouse`, bucket `lakehouse`, `key-prefix` `warehouse`, `endpoint` and `sts-endpoint` `http://seaweedfs.localhost:8333`, `region` `local`, `path-style-access` true, `flavor` `s3-compat`, `sts-enabled` true, `remote-signing-enabled` false, credential type `access-key` with `aws-access-key-id` / `aws-secret-access-key`, `delete-profile` `{"type": "hard"}`, project id `00000000-0000-0000-0000-000000000000`.
- `lakekeeper-setup` must check before it acts: `GET /management/v1/info` has `"bootstrapped"`; a second `POST /management/v1/bootstrap` returns 400; `GET /management/v1/warehouse` returns `{"warehouses": [{"name": ...}]}`.

- [ ] **Step 1: Write the failing unit test** in `tests/unit/test_setup_env.py` (Review Focus 5)

```python
def test_setup_env_keeps_existing_secrets(tmp_path):
    env_file = tmp_path / ".env"
    run = lambda: subprocess.run(["bash", str(REPO_ROOT / "scripts/setup_env.sh")],
                                 env={**os.environ, "ENV_FILE": str(env_file)}, check=True)
    run()
    first = env_file.read_text()
    assert {line.split("=")[0] for line in first.splitlines() if line} == {
        "POSTGRES_PASSWORD", "LAKEKEEPER_PG_ENCRYPTION_KEY", "SEAWEED_ACCESS_KEY",
        "SEAWEED_SECRET_KEY", "SEAWEED_STS_SIGNING_KEY"}
    run()
    assert env_file.read_text() == first
    assert stat.S_IMODE(env_file.stat().st_mode) == 0o600
```

- [ ] **Step 2: Run it.** Expected: FAIL, script not found.
- [ ] **Step 3: Write `scripts/setup_env.sh`** (random values from `openssl rand`; hex for anything that goes into a URL) and `.env.example` listing the five names. Run the test: PASS.
- [ ] **Step 4: Write the failing integration tests** in `tests/integration/test_services.py`

```python
pytestmark = pytest.mark.integration

def test_catalog_is_bootstrapped():
    info = management("/management/v1/info")
    assert info["bootstrapped"] is True
    assert info["version"] == "0.15.1"

def test_warehouse_profile():
    [wh] = [w for w in management("/management/v1/warehouse")["warehouses"] if w["name"] == "lakehouse"]
    profile = wh["storage-profile"]
    assert profile["sts-enabled"] is True
    assert profile["remote-signing-enabled"] is False
    assert profile["flavor"] == "s3-compat"
    assert profile["path-style-access"] is True
    assert profile["endpoint"].startswith("http://seaweedfs.localhost:8333")

def test_ports_bind_to_loopback_only():
    services = [json.loads(line) for line in subprocess.run(
        ["docker", "compose", "ps", "--format", "json"], capture_output=True, text=True, check=True
    ).stdout.splitlines()]
    published = [p for s in services for p in s["Publishers"] if p["PublishedPort"]]
    assert published and all(p["URL"] in ("127.0.0.1", "::1") for p in published)

def test_up_twice_is_safe():
    subprocess.run(["make", "up"], check=True, cwd=REPO_ROOT)
    names = [w["name"] for w in management("/management/v1/warehouse")["warehouses"]]
    assert names.count("lakehouse") == 1
```

The field names `Publishers`, `PublishedPort` and `URL` are from memory of `docker compose ps --format json`. Print one line of the real output first and adjust the test to its actual shape.

- [ ] **Step 5: Run them.** `uv run pytest -m integration tests/integration/test_services.py -v`. Expected: FAIL, connection refused.
- [ ] **Step 6: Write `compose.yaml`, the Makefile targets and the conftest helpers.** Stop the spike's containers first if they are running (`docker compose -f spike/compose.yaml stop`): they use the same ports.
- [ ] **Step 7: `make setup && make up`, then run the tests.** Expected: 4 passed. Check `docker compose ps -a`: `lakekeeper-migrate` and `lakekeeper-setup` exited 0.
- [ ] **Step 8: Add a Makefile target `test-integration`** (`uv run pytest -m integration`). Commit and push.

---

### Task 3: Connection, writer lock and the test warehouse

**Files:**
- Create: `src/mini_lakehouse/lakehouse.py`, `tests/unit/test_writer_lock.py`, `tests/integration/test_lakehouse.py`
- Modify: `tests/integration/conftest.py`

**Interfaces:**
- Consumes: `Settings`; `management`, `store_credentials` from the conftest.
- Produces in `lakehouse.py`:
  - `CATALOG = "lake"`
  - `connect(settings: Settings) -> duckdb.DuckDBPyConnection`: in-memory DuckDB with the memory limit, threads and a temp directory under the repo; loads `httpfs` and `iceberg`; runs `ATTACH '<warehouse>' AS lake (TYPE iceberg, URI '<catalog_uri>', AUTHORIZATION_TYPE 'none')`. No storage settings.
  - `class LakehouseUnavailable(RuntimeError)`
  - `writer_lock(settings: Settings, timeout_seconds: float = 600.0)`: context manager holding an exclusive `fcntl.flock` on `settings.lock_path`; raises `TimeoutError` when it cannot get it in time.
  - `latest_snapshot_id(con, table: str) -> int | None`: newest `snapshot_id` from `iceberg_snapshots(<table>)`, `None` for a table with no snapshot.
- Produces in the conftest: session fixture `test_settings -> Settings` that creates a warehouse named `test_<8 hex>` (same body as Task 2 with `key-prefix` equal to the name), yields `Settings` for it with `max_delete_share=1.0` and a lock path in a temp folder, and afterwards drops every table and namespace in it and deletes the warehouse (`DELETE /management/v1/warehouse/<id>` returns 204 on an empty warehouse). Function fixture `con(test_settings)` yields `connect(test_settings)`.

- [ ] **Step 1: Write the failing unit test** (Review Focus 3)

```python
def test_second_writer_waits_then_times_out(tmp_path):
    settings = dataclasses.replace(Settings.from_env(), lock_path=tmp_path / "lock")
    with writer_lock(settings):
        with pytest.raises(TimeoutError):
            with writer_lock(settings, timeout_seconds=0.3):
                pass
    with writer_lock(settings, timeout_seconds=0.3):   # free again after release
        pass
```

- [ ] **Step 2: Run it** (FAIL: import error), **implement `writer_lock`**, run again (PASS).
- [ ] **Step 3: Write the failing integration tests** in `tests/integration/test_lakehouse.py`

```python
pytestmark = pytest.mark.integration

def test_round_trip(con):
    con.execute("CREATE SCHEMA IF NOT EXISTS lake.t3")
    con.execute("CREATE TABLE lake.t3.a (id INTEGER)")
    assert latest_snapshot_id(con, "lake.t3.a") is None
    con.execute("INSERT INTO lake.t3.a VALUES (1), (2)")
    assert con.execute("SELECT count(*) FROM lake.t3.a").fetchone() == (2,)
    assert isinstance(latest_snapshot_id(con, "lake.t3.a"), int)

def test_credentials_are_scoped_to_one_table(con):
    # Port of spike/06_scope_probe.py: take the credentials returned for table a,
    # use them on a second plain DuckDB connection.
    con.execute("CREATE SCHEMA IF NOT EXISTS lake.t3")
    for name in ("scope_a", "scope_b"):
        con.execute(f"CREATE TABLE lake.t3.{name} AS SELECT 1 AS x")
    probe, file_a, file_b = vended_probe(con, "lake.t3.scope_a", "lake.t3.scope_b")
    assert probe.execute(f"SELECT count(*) FROM read_parquet('{file_a}')").fetchone() == (1,)
    with pytest.raises(duckdb.Error):
        probe.execute(f"SELECT count(*) FROM read_parquet('{file_b}')").fetchone()
    with pytest.raises(duckdb.Error):
        probe.execute(f"COPY (SELECT 1) TO '{file_b.rsplit('/', 1)[0]}/x.parquet' (FORMAT parquet)")

def test_unreachable_catalog_names_the_uri(test_settings):   # Review Focus 4
    broken = dataclasses.replace(test_settings, catalog_uri="http://127.0.0.1:1/catalog")
    with pytest.raises(LakehouseUnavailable) as err:
        connect(broken)
    assert "http://127.0.0.1:1/catalog" in str(err.value) and "make up" in str(err.value)
```

`vended_probe` is a helper in the test module: it reads `config` from `iceberg_load_table_response(<table a>)`, creates an S3 secret on a new connection from `s3.access-key-id`, `s3.secret-access-key`, `s3.session-token` with `ENDPOINT 'seaweedfs.localhost:8333'`, `URL_STYLE 'path'`, `USE_SSL false`, and returns one data file path of each table from `iceberg_files`.

- [ ] **Step 4: Run them** (FAIL), **implement `connect`, `LakehouseUnavailable`, `latest_snapshot_id` and the fixtures**, run again. Expected: 3 passed, and after the session `management("/management/v1/warehouse")` lists no `test_` warehouse.
- [ ] **Step 5: Commit and push.**

---

### Task 4: The source

**Files:**
- Create: `src/mini_lakehouse/source.py`, `tests/support/__init__.py`, `tests/support/ghcn_fixture.py`, `tests/fixtures/ghcn/ghcnd-stations.txt`, `tests/fixtures/ghcn/ghcnd-countries.txt`, `tests/fixtures/ghcn/ghcnd-states.txt`, `tests/unit/test_source.py`

**Interfaces:**
- Produces `GhcnSource(root: str)` (frozen dataclass) with:
  - `year_glob(year: int) -> str`: `<root>/parquet/by_year/YEAR=<year>/*/*.parquet`
  - `observations_sql(year: int) -> str`: a SELECT with columns `station_id`, `obs_date` (DATE, from `yyyymmdd` text), `element`, `data_value` (BIGINT), `m_flag`, `q_flag`, `s_flag`, `obs_time`, read with `hive_partitioning = true`
  - `year_scope(year: int) -> str`: `obs_date BETWEEN DATE '<year>-01-01' AND DATE '<year>-12-31'`
  - `stations_sql() -> str`: columns `station_id`, `latitude` (DOUBLE), `longitude` (DOUBLE), `elevation` (DOUBLE), `state`, `name`, `gsn_flag`, `hcn_crn_flag`, `wmo_id`; text trimmed, blank as NULL; elevation left as published (`-999.9` stays)
  - `countries_sql() -> str`, `states_sql() -> str`: columns `code`, `name`
  - Fixed-width positions are in spec 6.2. Parse in SQL from one text column per line.
- Produces in `tests/support/ghcn_fixture.py`:
  - `Obs = tuple[str, str, str, int, str | None]` meaning `(station_id, yyyymmdd, element, value, q_flag)`
  - `BASE: dict[int, list[Obs]]` and `CHANGED_2025: list[Obs]` (below)
  - `write_year(root: Path, year: int, rows: list[Obs]) -> None`: writes Parquet files in NOAA's layout with NOAA's column names and types (spec 6.2); replaces the year's folder
  - `write_reference(root: Path) -> None`: copies the three fixture text files into `root`
  - `make_source(root: Path) -> GhcnSource`: writes `BASE` and the reference files, returns `GhcnSource(str(root))`

The fixture data, used by every later test:

```python
A, B = "ACW00011604", "AE000041196"
BASE = {
    2024: [(A, "20240101", "TMAX", 289, None), (A, "20240101", "TMIN", 233, None),
           (A, "20240101", "PRCP", 12, None),  (A, "20240102", "TMAX", 291, None),
           (B, "20240101", "TMAX", 250, None), (B, "20240101", "TMIN", 999, "G")],
    2025: [(A, "20250101", "TMAX", 300, None), (B, "20250101", "PRCP", 0, None),
           (B, "20250101", "SNOW", 5, None),   (B, "20250102", "TAVG", 200, None)],
}
# 2025 republished: A's TMAX corrected, B's PRCP and SNOW withdrawn, one new row for A.
CHANGED_2025 = [(A, "20250101", "TMAX", 305, None), (B, "20250102", "TAVG", 200, None),
                (A, "20250103", "TMIN", 210, None)]
```

- [ ] **Step 1: Create the reference fixtures.** `ghcnd-stations.txt`: the lines for `ACW00011604`, `ACW00011647`, `AE000041196`, `AEM00041194` and `USW00094728`, copied byte for byte from `https://noaa-ghcn-pds.s3.amazonaws.com/ghcnd-stations.txt`. `ghcnd-countries.txt`: the `AC`, `AE` and `US` lines. `ghcnd-states.txt`: the `NY` line and two others. Keep trailing spaces. The tests below expect the names `United Arab Emirates`, `United States` and `NEW YORK`; if the copied lines spell a name differently, change the expected value in the tests of Tasks 4 and 8 to match the file, not the file.
- [ ] **Step 2: Write the failing tests** in `tests/unit/test_source.py`

```python
def test_year_glob_and_scope():
    src = GhcnSource("s3://noaa-ghcn-pds")
    assert src.year_glob(2025) == "s3://noaa-ghcn-pds/parquet/by_year/YEAR=2025/*/*.parquet"
    assert src.year_scope(2025) == "obs_date BETWEEN DATE '2025-01-01' AND DATE '2025-12-31'"

def test_observations(tmp_path):
    src = make_source(tmp_path)
    rows = duckdb.sql(src.observations_sql(2024) + " ORDER BY station_id, obs_date, element").fetchall()
    assert len(rows) == 6
    assert rows[0] == ("ACW00011604", date(2024, 1, 1), "PRCP", 12, None, None, None, None)
    assert [r[5] for r in rows if r[0] == "AE000041196" and r[2] == "TMIN"] == ["G"]

def test_stations(tmp_path):
    src = make_source(tmp_path)
    rows = {r[0]: r for r in duckdb.sql(src.stations_sql()).fetchall()}
    assert rows["ACW00011604"] == ("ACW00011604", 17.1167, -61.7833, 10.1, None,
                                   "ST JOHNS COOLIDGE FLD", None, None, None)
    assert rows["AE000041196"][5:] == ("SHARJAH INTER. AIRP", "GSN", None, "41196")
    assert rows["USW00094728"][4] == "NY"

def test_countries_and_states(tmp_path):
    src = make_source(tmp_path)
    assert ("AE", "United Arab Emirates") in duckdb.sql(src.countries_sql()).fetchall()
    assert ("NY", "NEW YORK") in duckdb.sql(src.states_sql()).fetchall()
```

- [ ] **Step 3: Run them** (FAIL), **implement the helper and `GhcnSource`**, run again. Expected: 4 passed.
- [ ] **Step 4: Commit and push.**

---

### Task 5: The change set

**Files:**
- Create: `src/mini_lakehouse/changes.py`, `tests/unit/test_changes.py`

**Interfaces:**
- Produces:
  - `class SourceError(Exception)`
  - `@dataclass(frozen=True) class Changes: inserted: int; updated: int; deleted: int; source_rows: int; live_rows: int` (`live_rows` counts target rows in the scope with `_deleted_at IS NULL` before the change)
  - `validate_source(con, *, source_sql: str, key: Sequence[str], scope: str | None, label: str) -> int`: returns the source row count. Raises `SourceError`, with `label` in the message, when the files are missing or unreadable, a key column is missing, there are no rows, a key occurs twice, or (with a scope) any row falls outside it.
  - `compute_changes(con, *, source_sql: str, target: str, key: Sequence[str], compared: Sequence[str], scope: str | None) -> Changes`: creates the temporary table `_changes` with the key columns, the compared columns and `_action`, and returns the counts.
- `_action` rules (spec 8.2), comparing the source with the target rows inside the scope:
  - key only in the source: `'insert'`
  - key in both, and a compared column `IS DISTINCT FROM` the target's, or the target row has `_deleted_at` set: `'update'`
  - key only in the target, and `_deleted_at IS NULL`: `'delete'`
  - otherwise no row
- The target only needs the key, the compared columns and `_deleted_at`, so these tests run on plain in-memory tables.

- [ ] **Step 1: Write the failing tests** in `tests/unit/test_changes.py`

```python
KEY, COMPARED = ["id"], ["v", "flag"]

@pytest.fixture
def con():
    c = duckdb.connect()
    c.execute("CREATE TABLE t (id INTEGER, v INTEGER, flag VARCHAR, _deleted_at TIMESTAMPTZ)")
    c.execute("INSERT INTO t VALUES (1, 10, NULL, NULL), (2, 20, 'a', NULL), "
              "(3, 30, NULL, NULL), (4, 40, NULL, now())")
    return c

def changes(con, source_sql, scope=None):
    counts = compute_changes(con, source_sql=source_sql, target="t", key=KEY, compared=COMPARED, scope=scope)
    return counts, dict(con.execute("SELECT id, _action FROM _changes").fetchall())

def test_new_changed_unchanged_removed_restored(con):
    counts, actions = changes(con, "SELECT * FROM (VALUES (1, 10, NULL), (2, 21, 'a'), (4, 40, NULL), (9, 90, NULL)) s(id, v, flag)")
    assert actions == {2: "update", 4: "update", 9: "insert", 3: "delete"}   # 1 is unchanged
    assert counts == Changes(inserted=1, updated=2, deleted=1, source_rows=4, live_rows=3)

def test_null_to_value_is_a_change_and_null_to_null_is_not(con):
    _, actions = changes(con, "SELECT * FROM (VALUES (1, 10, 'x'), (2, 20, 'a'), (3, 30, NULL)) s(id, v, flag)")
    assert actions == {1: "update"}

def test_identical_source_gives_no_changes(con):
    counts, actions = changes(con, "SELECT id, v, flag FROM t WHERE _deleted_at IS NULL")
    assert actions == {} and (counts.inserted, counts.updated, counts.deleted) == (0, 0, 0)

def test_scope_limits_what_can_be_deleted(con):
    _, actions = changes(con, "SELECT * FROM (VALUES (1, 10, NULL)) s(id, v, flag)", scope="id <= 2")
    assert actions == {2: "delete"}          # 3 is outside the scope and untouched

@pytest.mark.parametrize("source_sql, scope, fragment", [
    ("SELECT * FROM read_parquet('/no/such/YEAR=2031/*/*.parquet')", None, "2031"),          # Review Focus 1
    ("SELECT * FROM (VALUES (1, 1, NULL), (5, 1, NULL)) s(id, v, flag)", "id <= 2", "outside"),  # Review Focus 2
    ("SELECT * FROM (VALUES (1, 1, NULL), (1, 2, NULL)) s(id, v, flag)", None, "duplicate"),
    ("SELECT * FROM (VALUES (1, 1, NULL)) s(id, v, flag) WHERE false", None, "empty"),
    ("SELECT 1 AS wrong", None, "id"),
])
def test_validate_source_rejects(con, source_sql, scope, fragment):
    with pytest.raises(SourceError) as err:
        validate_source(con, source_sql=source_sql, key=KEY, scope=scope, label="year 2031")
    assert fragment in str(err.value) and "year 2031" in str(err.value)

def test_validate_source_returns_the_row_count(con):
    assert validate_source(con, source_sql="SELECT 1 AS id UNION ALL SELECT 2", key=KEY, scope=None, label="x") == 2
```

- [ ] **Step 2: Run them** (FAIL), **implement `changes.py`** with a `FULL OUTER JOIN` on the key between the source and the scoped target (the query in spec 15 took 16 s for a year), run again. Expected: all passed.
- [ ] **Step 3: Commit and push.**

---

### Task 6: RAW tables and the sync

**Files:**
- Create: `src/mini_lakehouse/tables.py`, `src/mini_lakehouse/sync.py`, `tests/integration/test_sync.py`, `tests/integration/test_table_format.py`

**Interfaces:**
- Consumes: `connect`, `latest_snapshot_id`, `validate_source`, `compute_changes`, `Changes`, `SourceError`, `GhcnSource`, the fixture helper.
- Produces in `tables.py`:
  - `@dataclass(frozen=True) class TableSpec: name: str; columns: tuple[tuple[str, str], ...]; key: tuple[str, ...]; partitioned_by: str | None = None`, with property `compared` (every column not in the key)
  - `GHCN_DAILY` (`lake.raw.ghcn_daily`, columns from `observations_sql`, key `station_id, obs_date, element`, `partitioned_by="year(obs_date)"`), `GHCN_STATIONS` (`lake.raw.ghcn_stations`, key `station_id`), `GHCN_COUNTRIES`, `GHCN_STATES` (key `code`)
  - `ensure_table(con, spec: TableSpec) -> None`: `CREATE SCHEMA IF NOT EXISTS`, then `CREATE TABLE IF NOT EXISTS` with the spec's columns plus `_loaded_at`, `_updated_at`, `_deleted_at` (all `TIMESTAMPTZ`) and the partitioning
- Produces in `sync.py`:
  - `class DeleteGuardError(Exception)`
  - `@dataclass(frozen=True) class SyncResult: inserted: int; updated: int; deleted: int; source_rows: int; live_rows: int; snapshot_id: int | None` (`live_rows` after the sync; `snapshot_id` is `None` when nothing was written)
  - `sync_table(con, spec: TableSpec, *, source_sql: str, scope: str | None, label: str, max_delete_share: float, allow_mass_delete: bool = False, now: datetime | None = None) -> SyncResult`
- Behaviour (spec 8.2): ensure the table; validate; if the scope holds no rows at all, one plain `INSERT` stamped `now`; otherwise compute the change set; raise `DeleteGuardError` when `deleted > max_delete_share * live_rows` and not `allow_mass_delete`; apply; write nothing when the change set is empty. The caller holds the writer lock.
- The apply statement. This shape is verified on Iceberg (one statement, one snapshot); `<ts>` is `now` as a `TIMESTAMPTZ` literal:

```sql
MERGE INTO <target> AS t USING _changes AS s ON (<key equality>)
WHEN MATCHED AND s._action = 'delete' THEN UPDATE SET _deleted_at = <ts>, _updated_at = <ts>
WHEN MATCHED THEN UPDATE SET <compared = s.compared>, _deleted_at = NULL, _updated_at = <ts>
WHEN NOT MATCHED THEN INSERT VALUES (<key and compared from s>, <ts>, <ts>, NULL)
```

- [ ] **Step 1: Write the failing sync tests** in `tests/integration/test_sync.py`. A module fixture gives each test a fresh `lake.raw.ghcn_daily` (drop it first) and `src = make_source(tmp_path)`.

```python
pytestmark = pytest.mark.integration
T = "lake.raw.ghcn_daily"

def sync_year(con, src, year, **kw):
    return sync_table(con, GHCN_DAILY, source_sql=src.observations_sql(year), scope=src.year_scope(year),
                      label=f"year {year}", max_delete_share=kw.pop("max_delete_share", 1.0), **kw)

def test_first_load_inserts_everything(con, src):
    r = sync_year(con, src, 2025)
    assert (r.inserted, r.updated, r.deleted, r.source_rows, r.live_rows) == (4, 0, 0, 4, 4)
    assert r.snapshot_id == latest_snapshot_id(con, T)

def test_unchanged_source_writes_nothing(con, src):          # success criterion 3
    first = sync_year(con, src, 2025)
    again = sync_year(con, src, 2025)
    assert (again.inserted, again.updated, again.deleted, again.snapshot_id) == (0, 0, 0, None)
    assert latest_snapshot_id(con, T) == first.snapshot_id

def test_changed_source_writes_only_the_differences(con, src, tmp_path):
    sync_year(con, src, 2024); sync_year(con, src, 2025)
    write_year(tmp_path, 2025, CHANGED_2025)
    stamp = datetime(2030, 1, 1, tzinfo=UTC)
    r = sync_year(con, src, 2025, now=stamp)
    assert (r.inserted, r.updated, r.deleted, r.live_rows) == (1, 1, 2, 3)
    touched = con.execute(f"SELECT station_id, element, data_value, _deleted_at IS NOT NULL FROM {T} "
                          "WHERE _updated_at = ? ORDER BY ALL", [stamp]).fetchall()
    assert touched == [("ACW00011604", "TMAX", 305, False), ("ACW00011604", "TMIN", 210, False),
                       ("AE000041196", "PRCP", 0, True), ("AE000041196", "SNOW", 5, True)]
    assert con.execute(f"SELECT count(*) FROM {T} WHERE year(obs_date) = 2024 AND _updated_at = ?", [stamp]).fetchone() == (0,)

def test_withdrawn_row_comes_back(con, src, tmp_path):
    sync_year(con, src, 2025)
    write_year(tmp_path, 2025, CHANGED_2025); sync_year(con, src, 2025)
    write_year(tmp_path, 2025, BASE[2025])
    r = sync_year(con, src, 2025)
    assert (r.inserted, r.updated, r.deleted) == (0, 3, 1)     # TMAX back to 300, PRCP and SNOW restored, TMIN withdrawn
    assert con.execute(f"SELECT count(*) FROM {T} WHERE _deleted_at IS NULL").fetchone() == (4,)

def test_guard_stops_a_truncated_source(con, src, tmp_path):
    first = sync_year(con, src, 2025)
    write_year(tmp_path, 2025, BASE[2025][:1])
    with pytest.raises(DeleteGuardError):
        sync_year(con, src, 2025, max_delete_share=0.05)
    assert latest_snapshot_id(con, T) == first.snapshot_id
    assert sync_year(con, src, 2025, max_delete_share=0.05, allow_mass_delete=True).deleted == 3

def test_bad_source_writes_nothing(con, src):
    first = sync_year(con, src, 2025)
    with pytest.raises(SourceError):
        sync_year(con, src, 2031)
    assert latest_snapshot_id(con, T) == first.snapshot_id

def test_reference_tables(con, src):
    r = sync_table(con, GHCN_STATIONS, source_sql=src.stations_sql(), scope=None, label="stations", max_delete_share=1.0)
    assert (r.inserted, r.live_rows) == (5, 5)
    assert sync_table(con, GHCN_STATIONS, source_sql=src.stations_sql(), scope=None, label="stations", max_delete_share=1.0).snapshot_id is None
```

- [ ] **Step 2: Run them** (FAIL), **implement `tables.py` and `sync.py`**, run again. Expected: 7 passed.
- [ ] **Step 3: Write the table-format tests** in `tests/integration/test_table_format.py` (success criterion 6). They pass as soon as they are written if the sync is right; a failure here is a finding, not a missing feature.

```python
pytestmark = pytest.mark.integration
T = "lake.raw.ghcn_daily"

def test_failed_write_leaves_the_table_unchanged(con, src):
    before = sync_year(con, src, 2025).snapshot_id
    con.execute("BEGIN")
    con.execute(f"DELETE FROM {T}")
    with pytest.raises(duckdb.Error):
        con.execute(f"INSERT INTO {T} SELECT * FROM no_such_table")
    con.execute("ROLLBACK")
    assert latest_snapshot_id(con, T) == before
    assert connect_fresh().execute(f"SELECT count(*) FROM {T}").fetchone() == (4,)

def test_old_version_stays_readable(con, src, tmp_path):
    before = sync_year(con, src, 2025).snapshot_id
    write_year(tmp_path, 2025, CHANGED_2025); sync_year(con, src, 2025)
    old = con.execute(f"SELECT data_value FROM {T} AT (VERSION => {before}) WHERE element = 'TMAX'").fetchone()
    new = con.execute(f"SELECT data_value FROM {T} WHERE element = 'TMAX'").fetchone()
    assert (old, new) == ((300,), (305,))

def test_a_column_can_be_added(con, src):
    before = sync_year(con, src, 2025).snapshot_id
    con.execute(f"ALTER TABLE {T} ADD COLUMN note VARCHAR")
    con.execute(f"UPDATE {T} SET note = 'checked' WHERE element = 'TMAX'")
    assert con.execute(f"SELECT count(*) FROM {T} WHERE note IS NULL").fetchone() == (3,)
    old_columns = [d[0] for d in con.execute(f"SELECT * FROM {T} AT (VERSION => {before}) LIMIT 0").description]
    assert "note" not in old_columns

def test_rows_can_be_updated_and_deleted(con, src):
    sync_year(con, src, 2025)
    con.execute(f"UPDATE {T} SET m_flag = 'Z' WHERE element = 'SNOW'")
    con.execute(f"DELETE FROM {T} WHERE element = 'TAVG'")
    assert con.execute(f"SELECT count(*), count(m_flag) FROM {T}").fetchone() == (3, 1)
```

`sync_year`, `src` and `connect_fresh` (a new `connect(test_settings)`) move to `tests/integration/conftest.py` so both modules share them.

- [ ] **Step 4: Run them.** Expected: 4 passed.
- [ ] **Step 5: Commit and push.**

---

### Task 7: One DuckDB version: the driver and the dbt runtime

**Files:**
- Create: `scripts/setup_driver.py`, `src/mini_lakehouse/dbt_runtime.py`, `dbt_project/dbt_project.yml`, `dbt_project/profiles.yml`, `dbt_project/catalogs.yml`, `dbt_project/macros/generate_schema_name.sql`, `tests/unit/test_dbt_runtime.py`, `tests/integration/test_dbt_runtime.py`
- Modify: `Makefile` (`setup` also runs `uv run python scripts/setup_driver.py`)

**Interfaces:**
- Consumes: `Settings`, `REPO_ROOT`, `writer_lock`.
- Produces in `dbt_runtime.py`:
  - `DRIVER_DIR = REPO_ROOT / ".drivers"`, `MANIFEST_DIR = DRIVER_DIR / "manifests"`, `DBT_PROJECT_DIR = REPO_ROOT / "dbt_project"`
  - `class DriverMismatch(RuntimeError)`
  - `library_version(path: Path) -> str`: calls `duckdb_library_version()` in the shared library through `ctypes`, returns it without the leading `v`
  - `check_driver(manifest_dir: Path = MANIFEST_DIR) -> None`: raises `DriverMismatch` when `duckdb.toml` is missing, the library it names is missing, or `library_version` differs from `duckdb.__version__`. The message says to run `make setup`.
  - `dbt_env(settings: Settings) -> dict[str, str]`: the current environment plus `ADBC_DRIVER_PATH`, the two telemetry switches, `LAKEHOUSE_CATALOG_URI`, `LAKEHOUSE_WAREHOUSE`, `LAKEHOUSE_MEMORY_LIMIT`
  - `run_dbt(args: Sequence[str], settings: Settings) -> subprocess.CompletedProcess[str]`: runs `check_driver`, takes `writer_lock`, runs `dbt <args> --profiles-dir .` in `DBT_PROJECT_DIR` with `dbt_env`, captures output, does not raise on a non-zero exit
  - `python -m mini_lakehouse.dbt_runtime <dbt args>`: prints dbt's output and exits with its code
- `scripts/setup_driver.py`: downloads `https://github.com/duckdb/duckdb/releases/download/v2.0.1/duckdb-shared-libs-linux-amd64.tar.gz`, checks SHA-256 `e25502612fed533a243b61f23a2a574daad030e7e88906222a5f0ab30d06769e`, extracts `libduckdb.so` to `.drivers/libduckdb-2.0.1/`, and writes `.drivers/manifests/duckdb.toml` in the form of `spike/drivers/manifests/duckdb.toml` with the absolute library path. It does nothing when the manifest already passes `check_driver`. It refuses, with a clear message, on anything but Linux x86-64.

Exact dbt config (verified keys; spec 6.6):

```yaml
# dbt_project/catalogs.yml
catalogs:
  - name: lake
    type: iceberg_rest
    table_format: iceberg
    config:
      duckdb:
        endpoint: "{{ env_var('LAKEHOUSE_CATALOG_URI', 'http://localhost:8181/catalog') }}"
        warehouse: "{{ env_var('LAKEHOUSE_WAREHOUSE', 'lakehouse') }}"
        authorization_type: NONE
        access_delegation_mode: VENDED_CREDENTIALS
```

```yaml
# dbt_project/profiles.yml
mini_lakehouse:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: ":memory:"
      schema: main
      threads: 4
      extensions:
        - httpfs
        - iceberg
      settings:
        memory_limit: "{{ env_var('LAKEHOUSE_MEMORY_LIMIT', '3GB') }}"
```

`dbt_project.yml`: `name: mini_lakehouse`, `profile: mini_lakehouse`, `flags: {use_catalogs_v2: true}`, and for both `models` and `seeds` under `mini_lakehouse`: `+catalog_name: lake`, with `+schema: staging` for `models/staging` and for seeds, and `+schema: marts` for `models/marts`. Copy `generate_schema_name.sql` unchanged from `weather-pipeline`.

- [ ] **Step 1: Write the failing unit tests**

```python
def test_check_driver_needs_a_manifest(tmp_path):
    with pytest.raises(DriverMismatch, match="make setup"):
        check_driver(tmp_path)

def test_check_driver_rejects_another_version(tmp_path, monkeypatch):
    lib = tmp_path / "libduckdb.so"; lib.write_bytes(b"")
    (tmp_path / "duckdb.toml").write_text(f"[Driver]\nentrypoint = 'duckdb_adbc_init'\n[Driver.shared]\nlinux_amd64 = '{lib}'\n")
    monkeypatch.setattr(dbt_runtime, "library_version", lambda path: "1.5.4")
    with pytest.raises(DriverMismatch, match="1.5.4"):
        check_driver(tmp_path)

def test_dbt_env(tmp_path):
    env = dbt_env(dataclasses.replace(Settings.from_env(), warehouse="test_x"))
    assert env["ADBC_DRIVER_PATH"] == str(MANIFEST_DIR)
    assert env["DBT_SEND_ANONYMOUS_USAGE_STATS"] == "false" and env["DBT_DISABLE_VERSION_CHECK"] == "true"
    assert env["LAKEHOUSE_WAREHOUSE"] == "test_x"
```

- [ ] **Step 2: Run them** (FAIL), **implement `dbt_runtime.py`**, run again (PASS).
- [ ] **Step 3: Write the failing integration test**

```python
pytestmark = pytest.mark.integration

def test_dbt_runs_the_same_duckdb_as_python(test_settings):      # the version guard
    check_driver()
    out = run_dbt(["show", "--inline", "select version() as duckdb_version"], test_settings)
    assert out.returncode == 0, out.stdout
    assert f"v{duckdb.__version__}" in out.stdout
```

- [ ] **Step 4: Run it** (FAIL: no manifest), **write `scripts/setup_driver.py` and the dbt project files**, run `make setup`, run the test again. Expected: PASS, and `ls ~/.cache/com.getdbt/adbc/*/` shows no file newer than this session (dbt did not fall back to its own driver).
- [ ] **Step 5: Commit and push.**

---

### Task 8: STAGING models

**Files:**
- Create: `dbt_project/macros/watermark.sql`, `dbt_project/seeds/ghcn_elements.csv`, `dbt_project/seeds/_seeds.yml`, `dbt_project/models/staging/_ghcn__sources.yml`, `dbt_project/models/staging/_staging.yml`, `dbt_project/models/staging/stg_ghcn__observations.sql`, `dbt_project/models/staging/stg_ghcn__stations.sql`, `dbt_project/tests/generic/is_between.sql`, `tests/integration/test_dbt_staging.py`
- Modify: `tests/integration/conftest.py`

**Interfaces:**
- Consumes: `run_dbt`, `sync_table`, the table specs, the fixture helper.
- Produces in the conftest: `load_raw(con, src) -> None` (syncs 2024, 2025 and the three reference tables) and `build(test_settings, *select: str) -> None` (runs `dbt build --select <select>`, asserts exit 0, shows the output on failure).
- Produces the dbt source `raw` (database `lake`, schema `raw`, tables `ghcn_daily`, `ghcn_stations`, `ghcn_countries`, `ghcn_states`) and:
  - macro `watermark()`: `(select coalesce(max(_updated_at), timestamptz '1900-01-01') from {{ this }})`
  - seed `ghcn_elements`: columns `element`, `description`, `unit`, `scale` (multiply the stored value by `scale` to get `unit`). Rows for the five core elements from NOAA's readme (TMAX and TMIN `degC` 0.1, PRCP `mm` 0.1, SNOW and SNWD `mm` 1) plus `TAVG`, `TOBS`, `AWND`, `WESD`, `EVAP` with units copied from the readme.
  - `stg_ghcn__observations` (watermark model; `unique_key=['station_id', 'obs_date', 'element']`; post-hook `alter table {{ this }} set partitioned by (year(obs_date))`): `station_id`, `obs_date`, `element`, `value` (BIGINT, NOAA's units), `measurement_flag`, `quality_flag`, `source_flag`, `obs_time`, `passed_quality_check` (the quality flag is NULL), `is_deleted` (`_deleted_at IS NOT NULL`), `_updated_at`
  - `stg_ghcn__stations` (difference model; `unique_key='station_id'`): `station_id`, `station_name`, `latitude`, `longitude`, `elevation_m` (NULL for `-999.9`), `state_code`, `state_name`, `country_code` (first two characters of the ID), `country_name`, `is_gsn` (BOOLEAN), `climate_network` (`HCN`, `CRN` or NULL), `wmo_id`, `is_deleted`. It never loses rows, because RAW keeps deleted rows.
- The watermark model's SELECT ends with `{% if is_incremental() %} where _updated_at > {{ watermark() }} {% endif %}`.
- The difference pattern, used here and in Task 9. dbt's merge updates every matched row, so the model must return only rows that differ:

```sql
with new as ( /* the full result */ )
{% if is_incremental() %}
select * from new except select <the same columns> from {{ this }}
{% else %}
select * from new
{% endif %}
```

- Tests in `_staging.yml`: `not_null` on every key column; `unique` on `stg_ghcn__stations.station_id`; `accepted_values` on `climate_network` (`HCN`, `CRN`); `is_between` (copied from `weather-pipeline`, using the `arguments:` key) on `latitude` (-90, 90) and `longitude` (-180, 180).

- [ ] **Step 1: Write the failing tests** in `tests/integration/test_dbt_staging.py`

```python
pytestmark = pytest.mark.integration
OBS, STA = "lake.staging.stg_ghcn__observations", "lake.staging.stg_ghcn__stations"

def test_first_build(con, src, test_settings):
    load_raw(con, src)
    build(test_settings, "staging")
    c = connect(test_settings)
    assert c.execute(f"SELECT count(*), count(*) FILTER (WHERE passed_quality_check) FROM {OBS}").fetchone() == (10, 9)
    assert c.execute(f"SELECT country_name, state_name, elevation_m FROM {STA} WHERE station_id = 'USW00094728'").fetchone()[:2] == ("United States", "NEW YORK")
    assert c.execute("SELECT count(*) FROM lake.staging.ghcn_elements WHERE element IN ('TMAX','TMIN','PRCP','SNOW','SNWD')").fetchone() == (5,)

def test_second_build_without_changes_writes_nothing(con, src, test_settings):
    load_raw(con, src); build(test_settings, "staging")
    before = {t: latest_snapshot_id(connect(test_settings), t) for t in (OBS, STA)}
    build(test_settings, "staging")
    assert {t: latest_snapshot_id(connect(test_settings), t) for t in (OBS, STA)} == before

def test_changes_and_deletions_arrive(con, src, test_settings, tmp_path):
    load_raw(con, src); build(test_settings, "staging")
    write_year(tmp_path, 2025, CHANGED_2025); sync_year(con, src, 2025)
    build(test_settings, "staging")
    rows = connect(test_settings).execute(
        f"SELECT station_id, element, value, is_deleted FROM {OBS} WHERE year(obs_date) = 2025 ORDER BY ALL").fetchall()
    assert rows == [("ACW00011604", "TMAX", 305, False), ("ACW00011604", "TMIN", 210, False),
                    ("AE000041196", "PRCP", 0, True), ("AE000041196", "SNOW", 5, True),
                    ("AE000041196", "TAVG", 200, False)]
```

If an unchanged merge still creates a snapshot for the watermark model, that is acceptable only if it writes no data files; then assert on the row counts of `iceberg_files` instead and note it in the README.

- [ ] **Step 2: Run them** (FAIL), **write the seed, macro, sources, models and tests**, run again. Expected: 3 passed, and dbt's own tests pass inside `build`.
- [ ] **Step 3: Commit and push.**

---

### Task 9: MARTS

**Files:**
- Create: `dbt_project/models/marts/_marts.yml`, `dim_station.sql`, `dim_element.sql`, `fct_daily_weather.sql`, `fct_station_month.sql` (all in `dbt_project/models/marts/`), `dbt_project/macros/delete_tombstones.sql`, `tests/integration/test_dbt_marts.py`

**Interfaces:**
- Consumes: the staging models, the seed, `watermark()`, `load_raw`, `build`.
- Produces:
  - `dim_station` (key `station_id`): the staging columns without `is_deleted`, live stations only
  - `dim_element` (key `element`): the seed's four columns
  - `fct_daily_weather` (key `daily_weather_id` = `station_id || '|' || obs_date`): `station_id`, `obs_date`, `tmax_c`, `tmin_c`, `prcp_mm` (stored value / 10.0), `snow_mm`, `snwd_mm` (stored value), `_updated_at`. Post-hooks, in this order: `{{ delete_tombstones() }}`, then `alter table {{ this }} set partitioned by (year(obs_date))`.
  - `fct_station_month` (key `station_month_id` = `station_id || '|' || month_start`): `station_id`, `month_start` (DATE), `avg_tmax_c`, `avg_tmin_c`, `total_prcp_mm`, `total_snow_mm`, `days_with_tmax`, `days_with_tmin`, `days_with_prcp`. Reads `fct_daily_weather` only.
  - Every mart has a bookkeeping column `_is_deleted` that is false in every stored row.
- Deletions (spec 8.5 rule 3). dbt's merge cannot delete, so a model emits the rows that must go with `_is_deleted = true`, the merge writes them, and the post-hook macro `delete_tombstones()` (`delete from {{ this }} where _is_deleted`) removes them. This merge-then-delete sequence is verified.
- A difference mart extends Task 8's pattern with the rows that vanished:

```sql
with new as ( /* the full result */ )
{% if is_incremental() %}
, current as (select <new's columns> from {{ this }})
select *, false as _is_deleted from (select * from new except select * from current)
union all
select c.*, true from current c anti join new n using (<key>)
{% else %}
select *, false as _is_deleted from new
{% endif %}
```

- `fct_daily_weather` is a watermark model that recomputes whole station-days:

```sql
with touched as (
    select distinct station_id, obs_date from {{ ref('stg_ghcn__observations') }}
    {% if is_incremental() %} where _updated_at > {{ watermark() }} {% endif %}
),
obs as (
    select s.*, (not s.is_deleted and s.passed_quality_check
                 and s.element in ('TMAX', 'TMIN', 'PRCP', 'SNOW', 'SNWD')) as counts
    from {{ ref('stg_ghcn__observations') }} s join touched using (station_id, obs_date)
)
select station_id || '|' || obs_date as daily_weather_id, station_id, obs_date,
       max(value) filter (where counts and element = 'TMAX') / 10.0 as tmax_c,
       /* tmin_c, prcp_mm, snow_mm, snwd_mm in the same way */
       max(_updated_at) as _updated_at,
       count(*) filter (where counts) = 0 as _is_deleted
from obs group by station_id, obs_date
```

- Tests in `_marts.yml`: `unique` and `not_null` on each key; `relationships` from both facts' `station_id` to `dim_station`; `is_between` on `tmax_c` and `tmin_c` (-90, 60), `prcp_mm` (0, 2000), `snow_mm` and `snwd_mm` (0, 20000). Task 13 checks these bounds against real data.

- [ ] **Step 1: Write the failing tests** in `tests/integration/test_dbt_marts.py`. Compare floating-point values with `pytest.approx`; the plain equality below shows the expected numbers.

```python
pytestmark = pytest.mark.integration
DAILY, MONTH = "lake.marts.fct_daily_weather", "lake.marts.fct_station_month"
A, B = "ACW00011604", "AE000041196"

def daily(c):
    return c.execute(f"SELECT station_id, obs_date, tmax_c, tmin_c, prcp_mm, snow_mm FROM {DAILY} ORDER BY 1, 2").fetchall()

def test_first_build(con, src, test_settings):
    load_raw(con, src); build(test_settings, "staging", "marts")
    c = connect(test_settings)
    assert daily(c) == [
        (A, date(2024, 1, 1), 28.9, 23.3, 1.2, None), (A, date(2024, 1, 2), 29.1, None, None, None),
        (A, date(2025, 1, 1), 30.0, None, None, None),
        (B, date(2024, 1, 1), 25.0, None, None, None),          # TMIN failed NOAA's check
        (B, date(2025, 1, 1), None, None, 0.0, 5)]              # 2025-01-02 has only TAVG: no row
    assert c.execute(f"SELECT avg_tmax_c, avg_tmin_c, total_prcp_mm, days_with_tmax FROM {MONTH} "
                     f"WHERE station_id = '{A}' AND month_start = DATE '2024-01-01'").fetchone() == (29.0, 23.3, 1.2, 2)
    assert c.execute(f"SELECT count(*) FROM {MONTH}").fetchone() == (4,)
    assert c.execute("SELECT count(*) FROM lake.marts.dim_station").fetchone() == (5,)
    assert c.execute("SELECT count(*) FROM lake.marts.dim_element").fetchone()[0] >= 5

def test_second_build_without_changes_writes_no_rows(con, src, test_settings):
    load_raw(con, src); build(test_settings, "staging", "marts")
    files = lambda: connect(test_settings).execute(f"SELECT count(*) FROM iceberg_files({DAILY})").fetchone()
    before = files()
    build(test_settings, "staging", "marts")
    assert files() == before

def test_marts_follow_changes_and_deletions(con, src, test_settings, tmp_path):
    load_raw(con, src); build(test_settings, "staging", "marts")
    write_year(tmp_path, 2025, CHANGED_2025); sync_year(con, src, 2025)
    build(test_settings, "staging", "marts")
    c = connect(test_settings)
    assert [r for r in daily(c) if r[1].year == 2025] == [
        (A, date(2025, 1, 1), 30.5, None, None, None), (A, date(2025, 1, 3), None, 21.0, None, None)]
    assert c.execute(f"SELECT station_id FROM {MONTH} WHERE month_start = DATE '2025-01-01'").fetchall() == [(A,)]
    assert c.execute(f"SELECT avg_tmax_c, avg_tmin_c FROM {MONTH} WHERE station_id = '{A}' AND month_start = DATE '2025-01-01'").fetchone() == (30.5, 21.0)
    for table in (DAILY, MONTH, "lake.marts.dim_station"):
        assert c.execute(f"SELECT count(*) FROM {table} WHERE _is_deleted").fetchone() == (0,)

def test_a_withdrawn_station_leaves_the_dimension(con, src, test_settings, tmp_path):
    load_raw(con, src); build(test_settings, "staging", "marts")
    stations = tmp_path / "ghcnd-stations.txt"
    stations.write_text("".join(l for l in stations.read_text().splitlines(keepends=True) if not l.startswith("ACW00011647")))
    sync_table(con, GHCN_STATIONS, source_sql=src.stations_sql(), scope=None, label="stations", max_delete_share=1.0)
    build(test_settings, "staging", "marts")
    assert connect(test_settings).execute("SELECT count(*) FROM lake.marts.dim_station WHERE station_id = 'ACW00011647'").fetchone() == (0,)
```

- [ ] **Step 2: Run them** (FAIL), **write the macro, models and tests**, run again. Expected: 4 passed.
- [ ] **Step 3: Commit and push.**

---

### Task 10: Dagster

**Files:**
- Create: `src/mini_lakehouse/dbt_project.py`, `src/mini_lakehouse/definitions.py`, `src/mini_lakehouse/defs/__init__.py`, `defs/resources.py`, `defs/ingestion.py`, `defs/dbt.py`, `defs/automation.py`, `.dagster_home/dagster.yaml`, `tests/unit/test_definitions.py`, `tests/integration/test_end_to_end.py`
- Modify: `Makefile`

**Interfaces:**
- Consumes: everything above. Follow `weather-pipeline/src/weather_pipeline/` for the wiring (`dbt_project.py`, `defs/dbt.py`, `defs/resources.py`) and its `tests/conftest.py` for parsing the manifest before tests import the dbt assets.
- Produces:
  - `resources.py`: `LakehouseResource(dg.ConfigurableResource)` with `settings() -> Settings` and a context manager `writer() -> Iterator[duckdb.DuckDBPyConnection]` that holds `writer_lock` and yields `connect(...)`; `GhcnSourceResource` with `get() -> GhcnSource`; resource keys `lakehouse`, `source`, `dbt`. `dbt` is a `DbtCliResource` for `DBT_PROJECT_DIR`.
  - `ingestion.py`: `YEARS = dg.StaticPartitionsDefinition([str(y) for y in range(1750, <current year> + 1)])`; asset `raw/ghcn_daily` (group `ingestion`, `partitions_def=YEARS`, `backfill_policy=dg.BackfillPolicy.single_run()`, retry policy with backoff, max 3) that syncs every year in the run's partition range in order; assets `raw/ghcn_stations`, `raw/ghcn_countries`, `raw/ghcn_states`. Each asset declares the checks `live_rows_match_source` and `no_duplicate_live_keys` and reports them from the `SyncResult` and one query. Metadata per materialization: `inserted`, `updated`, `deleted`, `source_rows`, `live_rows`, `snapshot_id`. `SourceError` and `DeleteGuardError` become `dg.Failure(allow_retries=False)`.
  - `dbt.py`: `lakehouse_dbt_assets` built with `@dbt_assets`, group `transform`, running `dbt build` with `env=dbt_env(...)` inside `writer_lock`, after `check_driver()`. The translator sets the automation condition from `automation.py`.
  - `automation.py`: `DBT_AFTER_UPSTREAM` (`eager()` with the `any_deps_missing` guard removed, as in `weather-pipeline`, because most year partitions are never loaded); jobs `raw_daily_job` and `raw_reference_job`; schedule `daily_refresh` with cron `0 12 * * *` UTC that returns two run requests: `raw_daily_job` with the tags `dagster/asset_partition_range_start` = previous year and `dagster/asset_partition_range_end` = current year, and `raw_reference_job`.
  - `.dagster_home/dagster.yaml`: `concurrency: runs: max_concurrent_runs: 1` (copy from `weather-pipeline`).
  - Makefile: `dev` (`DAGSTER_HOME=$(PWD)/.dagster_home uv run dg dev`), `load` (launches `raw/ghcn_daily` for `2024...<current year>`, then the three reference assets, then `group:transform`, using `uv run dg launch --assets ... --partition-range "a...b"` as in `weather-pipeline`'s CLAUDE.md), `backfill YEARS=a...b`, `full-refresh` (`uv run python -m mini_lakehouse.dbt_runtime build --full-refresh`).

- [ ] **Step 1: Write the failing unit tests** in `tests/unit/test_definitions.py`

```python
def test_assets_and_lineage():
    defs = load_definitions()
    keys = {k.to_user_string() for k in defs.resolve_asset_graph().get_all_asset_keys()}
    assert {"raw/ghcn_daily", "raw/ghcn_stations", "raw/ghcn_countries", "raw/ghcn_states",
            "staging/stg_ghcn__observations", "staging/stg_ghcn__stations", "staging/ghcn_elements",
            "marts/dim_station", "marts/dim_element", "marts/fct_daily_weather", "marts/fct_station_month"} <= keys
    graph = defs.resolve_asset_graph()
    assert dg.AssetKey(["raw", "ghcn_daily"]) in graph.get(dg.AssetKey(["staging", "stg_ghcn__observations"])).parent_keys

def test_year_partitions():
    keys = YEARS.get_partition_keys()
    assert keys[0] == "1750" and keys[-1] == str(date.today().year)

def test_daily_refresh_requests_two_years_and_the_reference_tables():
    context = dg.build_schedule_context(scheduled_execution_time=datetime(2026, 12, 1, 12, tzinfo=UTC))
    requests = list(daily_refresh(context))
    by_job = {r.job_name: r for r in requests}
    assert set(by_job) == {"raw_daily_job", "raw_reference_job"}
    assert by_job["raw_daily_job"].tags["dagster/asset_partition_range_start"] == "2025"
    assert by_job["raw_daily_job"].tags["dagster/asset_partition_range_end"] == "2026"
```

`load_definitions` is whatever `definitions.py` exposes; these tests need the driver manifest and a parsed dbt project but no services.

- [ ] **Step 2: Run them** (FAIL), **implement the Dagster modules**, run again (PASS). Then `uv run dg check defs` and `uv run dg list defs`: both succeed and list the assets, checks and the schedule.
- [ ] **Step 3: Write the failing end-to-end test** in `tests/integration/test_end_to_end.py` (success criterion 7 and the whole flow)

```python
pytestmark = pytest.mark.integration

def test_sync_then_dbt_then_a_changed_source(test_settings, tmp_path):
    src = make_source(tmp_path)
    resources = test_resources(test_settings, src)          # helper: the three resource objects for this warehouse

    assert dg.materialize([raw_ghcn_stations, raw_ghcn_countries, raw_ghcn_states], resources=resources).success
    for year in ("2024", "2025"):
        assert dg.materialize([raw_ghcn_daily], resources=resources, partition_key=year).success
    built = dg.materialize([lakehouse_dbt_assets], resources=resources)
    assert built.success
    assert all(e.passed for e in built.get_asset_check_evaluations())
    c = connect(test_settings)
    assert c.execute("SELECT count(*) FROM lake.marts.fct_daily_weather").fetchone() == (5,)

    write_year(tmp_path, 2025, CHANGED_2025)
    again = dg.materialize([raw_ghcn_daily], resources=resources, partition_key="2025")
    meta = again.get_asset_materialization_events()[0].step_materialization_data.materialization.metadata
    assert (meta["inserted"].value, meta["updated"].value, meta["deleted"].value) == (1, 1, 2)
    assert {e.check_name: e.passed for e in again.get_asset_check_evaluations()} == {
        "live_rows_match_source": True, "no_duplicate_live_keys": True}
    assert dg.materialize([lakehouse_dbt_assets], resources=resources).success
    assert connect(test_settings).execute(
        "SELECT count(*) FROM lake.marts.fct_station_month WHERE month_start = DATE '2025-01-01'").fetchone() == (1,)

def test_a_range_of_years_in_one_run(test_settings, tmp_path):
    resources = test_resources(test_settings, make_source(tmp_path))
    result = dg.materialize([raw_ghcn_daily], resources=resources, tags={
        "dagster/asset_partition_range_start": "2024", "dagster/asset_partition_range_end": "2025"})
    assert result.success
    assert connect(test_settings).execute("SELECT count(*) FROM lake.raw.ghcn_daily").fetchone() == (10,)

def test_a_bad_year_fails_without_retries(test_settings, tmp_path):
    resources = test_resources(test_settings, make_source(tmp_path))
    result = dg.materialize([raw_ghcn_daily], resources=resources, partition_key="1999", raise_on_error=False)
    assert not result.success
```

- [ ] **Step 4: Run them** (FAIL), **fix what the flow reveals**, run again. Expected: 3 passed.
- [ ] **Step 5: Settle the daily mechanism by hand.** `make dev`, switch on `daily_refresh` and the automation sensor in the UI, launch the schedule once from the UI ("test schedule"), and confirm: two runs, one after the other, then one dbt run (or two, with the second writing nothing). If the dbt assets do not start, use the fallback from spec 15. Record what happened in the commit message.
- [ ] **Step 6: Commit and push.**

---

### Task 11: Compaction

**Files:**
- Create: `src/mini_lakehouse/maintenance.py`, `src/mini_lakehouse/defs/maintenance.py`, `tests/integration/test_maintenance.py`
- Modify: `Makefile` (`compact`: `uv run python -m mini_lakehouse.maintenance`; accepts `ARGS=--all`)

**Interfaces:**
- Produces in `maintenance.py`:
  - `MAINTAINED = ("lake.raw.ghcn_daily", "lake.staging.stg_ghcn__observations", "lake.marts.fct_daily_weather", "lake.marts.fct_station_month")`
  - `@dataclass(frozen=True) class CompactionResult: table: str; data_files_before: int; delete_files_before: int; data_files_after: int; bytes_rewritten: int`
  - `needs_compaction(con, table: str, *, max_delete_files: int = 5, max_small_files: int = 20, small_file_bytes: int = 16 * 1024 * 1024) -> bool`: true when the table has more delete files than `max_delete_files`, or more data files below `small_file_bytes` than `max_small_files`
  - `compact(con, table: str, *, force: bool = False) -> CompactionResult | None`: `None` when not needed and not forced; otherwise `CALL iceberg_rewrite_data_files('<table>', min_input_files => 2)` (with `rewrite_all => true` when forced) and the result. The call's columns are in spec 6.4 and the DuckDB docs.
  - `python -m mini_lakehouse.maintenance [--all]`: compacts every table in `MAINTAINED` under the writer lock and prints one line per table.
- Produces in `defs/maintenance.py`: job `compaction_job` (one op looping over `MAINTAINED`, logging each result) and schedule `weekly_compaction`, cron `0 3 * * 0` UTC.

- [ ] **Step 1: Write the failing tests**

```python
pytestmark = pytest.mark.integration
T = "lake.raw.ghcn_daily"

def test_compaction_keeps_the_rows_and_removes_delete_files(con, src, tmp_path):
    sync_year(con, src, 2025)
    for rows in (CHANGED_2025, BASE[2025], CHANGED_2025):
        write_year(tmp_path, 2025, rows); sync_year(con, src, 2025)
    before = con.execute(f"SELECT * FROM {T} ORDER BY ALL").fetchall()
    assert needs_compaction(con, T, max_delete_files=1)
    result = compact(con, T, force=True)
    assert result.delete_files_before >= 1 and result.data_files_after >= 1
    assert con.execute(f"SELECT count(*) FROM iceberg_files({T}) WHERE content <> 0").fetchone() == (0,)
    assert con.execute(f"SELECT * FROM {T} ORDER BY ALL").fetchall() == before

def test_nothing_happens_below_the_threshold(con, src):
    snapshot = sync_year(con, src, 2025).snapshot_id
    assert compact(con, T) is None
    assert latest_snapshot_id(con, T) == snapshot
```

- [ ] **Step 2: Run them** (FAIL), **implement**, run again. Expected: 2 passed. Add `compaction_job` and `weekly_compaction` to `tests/unit/test_definitions.py`'s expectations.
- [ ] **Step 3: Commit and push.**

---

### Task 12: The integration CI job

**Files:**
- Modify: `.github/workflows/ci.yml`

**Interfaces:**
- Produces: a second job `integration` on `ubuntu-latest`: checkout, install uv, `make setup`, `make up`, `make test-integration`, and `make down` in a step that always runs. On failure it prints `docker compose logs --tail 200`.

- [ ] **Step 1: Check the endpoint name on a runner first.** Add a throwaway step `getent hosts seaweedfs.localhost` to the job. If it does not resolve to loopback, add a step that appends `127.0.0.1 seaweedfs.localhost` to `/etc/hosts`, and note in the README that this name must resolve to loopback on the host.
- [ ] **Step 2: Push and watch.** `gh run watch --exit-status`. Expected: both jobs green. The integration job must not contact NOAA: confirm that no test uses the default `GHCN_SOURCE_ROOT` by setting `GHCN_SOURCE_ROOT=/nonexistent` in the job's environment.
- [ ] **Step 3: Remove the throwaway step, commit and push.** Confirm the run is green again.

---

### Task 13: Real data: the default years and the full history in RAW

This task produces measurements for the README, and it adjusts thresholds to real data. Nothing here may be estimated: every number written down comes from a command that was run.

**Files:**
- Modify: `dbt_project/models/marts/_marts.yml`, `dbt_project/models/staging/_staging.yml` (only where real data requires it)
- Create: `docs/measurements.md`

- [ ] **Step 1: Load the default years.** `make up && make load`, timed. Expected: three year partitions, the reference tables, then a dbt build with every test and check passing (success criterion 2).
- [ ] **Step 2: Deal with failing tests honestly.** For each `is_between` or `relationships` failure, look at the failing rows. Widen a bound only to a physically sensible value, and say why in the YAML description. Make a test a warning only when the data is genuinely like that (for example observations from stations missing in NOAA's stations file), with the count in the description.
- [ ] **Step 3: Run `make load` again.** Record whether RAW got a new snapshot (success criterion 3: it must not, unless NOAA republished changed data in between; compare `inserted`, `updated`, `deleted` in the run metadata).
- [ ] **Step 4: Record for the default years:** rows per table, files and bytes per table (`iceberg_files`), time per step, SeaweedFS's memory (`docker stats --no-stream`), and the volume's size.
- [ ] **Step 5: Load the full history into RAW** (success criterion 8). Check free disk first (`df -h`): it needs roughly 12 GB by estimate. `make backfill YEARS=1750...2023`, timed. Do not build the dbt models on it. Record time, rows, bytes, and the store's memory.
- [ ] **Step 6: Decide what stays loaded.** The dbt models are promised for 2024 onward only, and they read all of RAW. Either keep the full history in a second warehouse for the measurement and leave the main one at the default years, or confirm by a timed run that the dbt build over the full RAW works within the machine's limits. Write down which, and why, in `docs/measurements.md`. If the dbt build over everything fails or exceeds an hour, that is the documented limit, not a bug to fix in this plan.
- [ ] **Step 7: Run compaction once** (`make compact`) and record what it did.
- [ ] **Step 8: Write `docs/measurements.md`** with the date, the machine, the commands and the numbers. Commit and push.

---

### Task 14: Documentation

**Files:**
- Create: `README.md`, `EXERCISES.md`, `CLAUDE.md`
- Modify: `docs/postponed.md`

- [ ] **Step 1: `README.md`.** In this order: what it is and why; an architecture diagram (the one in spec 7 is a starting point); quick start (`make setup`, `make up`, `make load`, `make dev`); how one change travels from NOAA to a mart, using a real example from `docs/measurements.md`; the access model, including the plain statement that the catalog is unauthenticated and bound to loopback; the design decisions with the number behind each (spec 4 and 6.8, and `docs/measurements.md`); known limitations, storage growth first; the commands; NOAA data attribution. Every claim points to a test or a measurement.
- [ ] **Step 2: `EXERCISES.md`,** in the style of `weather-pipeline/EXERCISES.md`: ordered, each with a **Check** and where useful a **Think**. Include at least: read a table as it was before a change; watch one withdrawn source row travel to a mart; trip the deletion guard and override it; add a column to a RAW table and read an old snapshot; add an element to `fct_daily_weather`; backfill a decade and full-refresh; find the files compaction left behind; write the orphan-file cleanup (the first postponed item that needs code).
- [ ] **Step 3: `CLAUDE.md`,** modelled on `weather-pipeline/CLAUDE.md`: commands, the parts that span several files (the DuckDB version rule, the writer lock, the deletion flow, the dbt model rules, the test warehouse), testing conventions, version constraints.
- [ ] **Step 4: Update `docs/postponed.md`** with anything this build postponed or learned (for example the first-build files that stay unpartitioned).
- [ ] **Step 5: Final check.** `make lint && make test && make test-integration` green locally; CI green; `git status` clean. Commit and push. Then use superpowers:finishing-a-development-branch.
