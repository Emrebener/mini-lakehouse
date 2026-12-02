import dataclasses
import os
import subprocess
import sys
from pathlib import Path

import pytest

from mini_lakehouse import dbt_runtime
from mini_lakehouse.dbt_runtime import (
    DBT_ENV_MARKER,
    DBT_PROJECT_DIR,
    MANIFEST_DIR,
    DriverMismatch,
    check_driver,
    dbt_env,
)
from mini_lakehouse.settings import Settings


def test_check_driver_needs_a_manifest(tmp_path):
    with pytest.raises(DriverMismatch, match="make setup"):
        check_driver(tmp_path)


def write_manifest(directory, library):
    (directory / "duckdb.toml").write_text(
        f"[Driver]\nentrypoint = 'duckdb_adbc_init'\n[Driver.shared]\nlinux_amd64 = '{library}'\n"
    )


def test_check_driver_needs_the_library(tmp_path):
    write_manifest(tmp_path, tmp_path / "missing.so")
    with pytest.raises(DriverMismatch, match="make setup"):
        check_driver(tmp_path)


def test_check_driver_rejects_another_version(tmp_path, monkeypatch):
    lib = tmp_path / "libduckdb.so"
    lib.write_bytes(b"")
    write_manifest(tmp_path, lib)
    monkeypatch.setattr(dbt_runtime, "library_version", lambda path: "1.5.4")
    with pytest.raises(DriverMismatch, match="1.5.4"):
        check_driver(tmp_path)


def test_check_driver_accepts_the_same_version(tmp_path, monkeypatch):
    lib = tmp_path / "libduckdb.so"
    lib.write_bytes(b"")
    write_manifest(tmp_path, lib)
    monkeypatch.setattr(dbt_runtime, "library_version", lambda path: dbt_runtime.duckdb.__version__)
    check_driver(tmp_path)


def test_dbt_env(tmp_path):
    env = dbt_env(dataclasses.replace(Settings.from_env(), warehouse="test_x"))
    assert env["ADBC_DRIVER_PATH"] == str(MANIFEST_DIR)
    assert env["DBT_SEND_ANONYMOUS_USAGE_STATS"] == "false"
    assert env["DBT_DISABLE_VERSION_CHECK"] == "true"
    assert env["LAKEHOUSE_WAREHOUSE"] == "test_x"
    assert env[DBT_ENV_MARKER] == "1"


def test_dbt_env_passes_the_memory_limit_and_threads():
    settings = dataclasses.replace(Settings.from_env(), memory_limit="1GB", threads=3)
    env = dbt_env(settings)
    assert env["LAKEHOUSE_MEMORY_LIMIT"] == "1GB"
    assert env["LAKEHOUSE_THREADS"] == "3"


def test_dbt_env_runs_dbt_in_utc_whatever_the_callers_zone(monkeypatch):
    monkeypatch.setenv("TZ", "America/New_York")
    assert dbt_env(Settings.from_env())["TZ"] == "UTC"


def test_check_driver_rejects_a_manifest_without_the_library_path(tmp_path):
    (tmp_path / "duckdb.toml").write_text("[Driver]\nentrypoint = 'duckdb_adbc_init'\n")
    with pytest.raises(DriverMismatch, match="make setup"):
        check_driver(tmp_path)


def test_check_driver_rejects_an_unparseable_manifest(tmp_path):
    (tmp_path / "duckdb.toml").write_text("[Driver\nthis is not toml")
    with pytest.raises(DriverMismatch, match="make setup"):
        check_driver(tmp_path)


def test_check_driver_rejects_a_library_that_is_not_a_shared_object(tmp_path):
    lib = tmp_path / "libduckdb.so"
    lib.write_text("not a shared object")
    write_manifest(tmp_path, lib)
    with pytest.raises(DriverMismatch, match="make setup"):
        check_driver(tmp_path)


@pytest.mark.parametrize("shell", ["bare", "with LAKEHOUSE_* exported"])
def test_dbt_without_dbt_env_stops_at_parse(tmp_path, shell):
    # Plain `dbt` would load its own DuckDB 1.5.4 in the host's zone, without the writer lock,
    # against the main warehouse (spec 6.5). The project refuses to load without dbt_env's marker.
    env = {k: v for k, v in os.environ.items() if k != DBT_ENV_MARKER}
    for name in ("LAKEHOUSE_WAREHOUSE", "LAKEHOUSE_CATALOG_URI"):
        env.pop(name, None)
    # dbt's own switches, as every dbt run here has them: no telemetry, no version check.
    env.update(
        ADBC_DRIVER_PATH=str(MANIFEST_DIR),
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
        DBT_DISABLE_VERSION_CHECK="true",
    )
    if shell != "bare":
        env.update(
            LAKEHOUSE_WAREHOUSE="lakehouse", LAKEHOUSE_CATALOG_URI="http://localhost:8181/catalog"
        )
    dbt = Path(sys.executable).parent / "dbt"
    result = subprocess.run(
        [str(dbt), "parse", "--profiles-dir", ".", "--target-path", str(tmp_path / "target")]
        + ["--log-path", str(tmp_path / "logs")],
        cwd=DBT_PROJECT_DIR,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    output = result.stdout + result.stderr
    assert result.returncode != 0, output
    assert "uv run python -m mini_lakehouse.dbt_runtime" in output, output
    assert not (tmp_path / "target" / "manifest.json").exists()
