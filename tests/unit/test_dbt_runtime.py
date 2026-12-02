import dataclasses

import pytest

from mini_lakehouse import dbt_runtime
from mini_lakehouse.dbt_runtime import MANIFEST_DIR, DriverMismatch, check_driver, dbt_env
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
