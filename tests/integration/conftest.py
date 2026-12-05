import dataclasses
import json
import os
import subprocess
import urllib.request
import uuid

import duckdb
import pytest

from mini_lakehouse.dbt_runtime import run_dbt
from mini_lakehouse.lakehouse import CATALOG, connect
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

MANAGEMENT_URL = "http://127.0.0.1:8181"


def management(path: str, method: str = "GET", body: dict | None = None) -> dict | None:
    """Call Lakekeeper's management API; returns the parsed JSON body, or None if empty."""
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        MANAGEMENT_URL + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        payload = response.read()
    return json.loads(payload) if payload else None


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


def warehouse_id(name: str) -> str:
    for warehouse in management("/management/v1/warehouse")["warehouses"]:
        if warehouse["name"] == name:
            return warehouse.get("id") or warehouse["warehouse-id"]
    raise LookupError(f"no warehouse named {name}")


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


@pytest.fixture(scope="session")
def test_settings(tmp_path_factory) -> Settings:
    """Settings for a throwaway warehouse `test_<8 hex>`, removed after the session."""
    name = f"test_{uuid.uuid4().hex[:8]}"
    create_warehouse(name)
    settings = dataclasses.replace(
        Settings.from_env(),
        warehouse=name,
        max_delete_share=1.0,
        lock_path=tmp_path_factory.mktemp("lock") / "lakehouse.lock",
    )
    try:
        yield settings
    finally:
        try:
            teardown = connect(settings)
            reset_lake(teardown)
            teardown.close()
        finally:
            management(f"/management/v1/warehouse/{warehouse_id(name)}", "DELETE")


@pytest.fixture
def con(test_settings):
    connection = connect(test_settings)
    yield connection
    connection.close()


@pytest.fixture
def lake(con):
    """The test warehouse, emptied before the test."""
    reset_lake(con)
    return con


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
