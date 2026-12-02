import dataclasses

import duckdb
import pytest

from mini_lakehouse.dbt_runtime import check_driver, run_dbt

pytestmark = pytest.mark.integration


def test_dbt_runs_the_same_duckdb_as_python(test_settings):  # the version guard
    check_driver()
    out = run_dbt(["show", "--inline", "select version() as duckdb_version"], test_settings)
    assert out.returncode == 0, out.stdout
    assert f"v{duckdb.__version__}" in out.stdout


def test_dbt_uses_the_configured_threads_and_memory_limit(test_settings):
    # Left alone, DuckDB in dbt takes one thread per core, and on real data (16 cores) the
    # unique test on fct_daily_weather then ran out of memory at the default 3GB limit.
    settings = dataclasses.replace(test_settings, memory_limit="1GB", threads=3)
    query = (
        "select current_setting('threads') as duckdb_threads, "
        "current_setting('memory_limit') as duckdb_memory"
    )
    out = run_dbt(["show", "--inline", query], settings)
    assert out.returncode == 0, out.stdout
    row = next(line for line in out.stdout.splitlines() if "GiB" in line or "MiB" in line)
    cells = [cell.strip() for cell in row.strip("│ ").split("┆")]
    assert cells[0] == "3"
    assert cells[1] == "953.6 MiB"  # 1GB is 10^9 bytes
