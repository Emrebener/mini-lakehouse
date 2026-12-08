import dataclasses
import os
import subprocess
import time
import uuid

import duckdb
import pytest

# management and warehouse_id: test_services.py and EXERCISES.md import them from here.
from mini_lakehouse.catalog import delete_warehouse, management, warehouse_id  # noqa: F401
from mini_lakehouse.dbt_runtime import run_dbt
from mini_lakehouse.lakehouse import CATALOG, connect
from mini_lakehouse.reclaim import purge_tables, reclaim
from mini_lakehouse.settings import REPO_ROOT, Settings
from mini_lakehouse.source import elements_sql
from mini_lakehouse.spark_runtime import run_spark
from mini_lakehouse.sync import sync_table
from mini_lakehouse.tables import (
    GHCN_COUNTRIES,
    GHCN_DAILY,
    GHCN_ELEMENTS,
    GHCN_STATES,
    GHCN_STATIONS,
)
from tests.support.ghcn_fixture import make_source

# Where create_warehouse runs scripts/lakekeeper_setup.sh.
MANAGEMENT_URL = "http://127.0.0.1:8181"


def store_credentials() -> tuple[str, str]:
    """The object-store key pair from .env: (access key, secret key)."""
    values = {}
    for line in (REPO_ROOT / ".env").read_text().splitlines():
        if line and not line.startswith("#"):
            name, _, value = line.partition("=")
            values[name] = value
    return values["SEAWEED_ACCESS_KEY"], values["SEAWEED_SECRET_KEY"]


SYSTEM_SCHEMAS = ("information_schema", "main", "pg_catalog")


def create_warehouse(name: str) -> None:
    """Create a warehouse with scripts/lakekeeper_setup.sh, run on the host as `make warehouse`
    runs it in Compose. Its files go under the bucket prefix `<name>/`."""
    access_key, secret_key = store_credentials()
    subprocess.run(
        ["sh", str(REPO_ROOT / "scripts" / "lakekeeper_setup.sh"), name],
        env={
            "PATH": os.environ["PATH"],
            "LAKEKEEPER_URL": MANAGEMENT_URL,
            "SEAWEED_ACCESS_KEY": access_key,
            "SEAWEED_SECRET_KEY": secret_key,
        },
        check=True,
        capture_output=True,
        timeout=60,
    )


def reset_lake(con: duckdb.DuckDBPyConnection) -> None:
    """Drop every table, view and namespace in the attached catalog."""
    rows = con.execute(
        "SELECT table_schema, table_name, table_type FROM information_schema.tables "
        f"WHERE table_catalog = '{CATALOG}'"
    ).fetchall()
    for schema, name, table_type in rows:
        kind = "VIEW" if "VIEW" in table_type else "TABLE"
        con.execute(f'DROP {kind} {CATALOG}."{schema}"."{name}"')
    schemas = con.execute(
        f"SELECT schema_name FROM information_schema.schemata WHERE catalog_name = '{CATALOG}'"
    ).fetchall()
    for (schema,) in schemas:
        if schema not in SYSTEM_SCHEMAS:
            con.execute(f'DROP SCHEMA {CATALOG}."{schema}"')


def purge_test_warehouse(settings: Settings, *, wait: bool = True) -> int:
    """purge_tables for the tests' own warehouse, and for nothing else.

    The session's warehouse is its climate warehouse too, which purge_tables refuses without
    allow_main=True; that flag also lets `lakehouse` through. So the name is checked here first:
    only a `test_<hex>` warehouse is ever purged by a fixture.
    """
    assert settings.warehouse.startswith("test_"), (
        f"the fixtures purge only a test_ warehouse, not {settings.warehouse}"
    )
    return purge_tables(settings, wait=wait, allow_main=True)


@pytest.fixture(scope="session")
def test_settings(tmp_path_factory) -> Settings:
    """Settings for a throwaway warehouse `test_<8 hex>`, removed after the session.

    At the end every table is dropped with purge, and the folders of tables that tests dropped
    with DuckDB, which asks for no purge, are reclaimed. Lakekeeper deletes a warehouse only once
    it has finished purging, those of the `lake` fixture included, so its folder then holds no
    file. Empty directories can stay in the filer.

    The warehouse is the climate job's target too, so the fixtures purge it through
    purge_test_warehouse.
    """
    name = f"test_{uuid.uuid4().hex[:8]}"
    create_warehouse(name)
    settings = dataclasses.replace(
        Settings.from_env(),
        warehouse=name,
        max_delete_share=1.0,
        lock_path=tmp_path_factory.mktemp("lock") / "lakehouse.lock",
        # The climate job reads and writes this warehouse too, never the real ones.
        climate_source=name,
        climate_warehouse=name,
    )
    try:
        yield settings
    finally:
        try:
            purge_test_warehouse(settings)
            reclaim(settings, apply=True)
        finally:
            delete_warehouse(name)


@pytest.fixture
def con(test_settings):
    connection = connect(test_settings)
    yield connection
    connection.close()


@pytest.fixture
def lake(test_settings, con):
    """The test warehouse, emptied before the test: every table dropped with purge.

    It does not wait: the catalog deletes the files in the background, and new tables get new
    folders.
    """
    purge_test_warehouse(test_settings, wait=False)
    return con


def wait_until(condition, timeout: float, interval: float = 1.0) -> None:
    """Poll `condition()` until it is true; TimeoutError after `timeout` seconds."""
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Not true after {timeout:g} s.")
        time.sleep(interval)


@pytest.fixture
def src(tmp_path):
    """A NOAA-layout source (BASE data) under tmp_path."""
    return make_source(tmp_path)


@pytest.fixture
def connect_fresh(test_settings):
    """A zero-argument callable that opens a new connection to the test warehouse."""
    return lambda: connect(test_settings)


@pytest.fixture
def spark_job(test_settings):
    """A callable that runs a job of spark/jobs/ through the runner and returns its result.

    By default the job sees one catalog, `lake`, on the test warehouse.
    """

    def run(script, *args, writes=False, catalogs=None, read_only=()):
        return run_spark(
            script,
            args,
            test_settings,
            catalogs=catalogs or {"lake": test_settings.warehouse},
            writes=writes,
            read_only=read_only,
        )

    return run


def sync_year(con, src, year, **kw):
    return sync_table(
        con,
        GHCN_DAILY,
        source_sql=src.observations_sql(year),
        scope=src.year_scope(year),
        label=f"year {year}",
        max_delete_share=kw.pop("max_delete_share", 1.0),
        **kw,
    )


def load_raw(con, src) -> None:
    """Sync 2024, 2025 and the three reference tables into RAW."""
    for year in (2024, 2025):
        sync_year(con, src, year)
    for spec, sql in (
        (GHCN_STATIONS, src.stations_sql()),
        (GHCN_COUNTRIES, src.countries_sql()),
        (GHCN_STATES, src.states_sql()),
        (GHCN_ELEMENTS, elements_sql()),
    ):
        sync_table(con, spec, source_sql=sql, scope=None, label=spec.name, max_delete_share=1.0)


def build(test_settings, *select: str) -> None:
    """Run `dbt build --select <select>` and assert it succeeded; the output shows on failure."""
    result = run_dbt(["build", "--select", *select], test_settings)
    assert result.returncode == 0, result.stdout + result.stderr


def vended_connection(con, table: str) -> tuple[duckdb.DuckDBPyConnection, str]:
    """A second, catalog-free connection holding the credentials that the catalog vends for
    `lake.<table>` (`table` is `namespace.name`), and the table's folder as an s3:// URI.

    Built as vended_probe in test_lakehouse.py builds one: the credentials reach this table's
    folder only. The caller closes the connection.
    """
    config, location = con.execute(
        f"SELECT config, metadata.location::VARCHAR FROM iceberg_load_table_response(lake.{table})"
    ).fetchone()
    probe = duckdb.connect()
    probe.execute("INSTALL httpfs; LOAD httpfs;")
    probe.execute(f"""
        CREATE SECRET vended (
            TYPE s3,
            KEY_ID '{config["s3.access-key-id"]}',
            SECRET '{config["s3.secret-access-key"]}',
            SESSION_TOKEN '{config["s3.session-token"]}',
            ENDPOINT 'seaweedfs.localhost:8333',
            URL_STYLE 'path',
            USE_SSL false,
            REGION 'local'
        )
    """)
    return probe, location


def table_files(con, table: str) -> set[str]:
    """Every object under the table's folder, as s3:// URIs (`table` is `namespace.name`).

    Listed in the store, not read from the table's metadata, so a file that no metadata
    references counts too.
    """
    probe, location = vended_connection(con, table)
    try:
        return {
            row[0] for row in probe.execute(f"SELECT file FROM glob('{location}/**')").fetchall()
        }
    finally:
        probe.close()
