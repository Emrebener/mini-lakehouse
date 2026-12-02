import duckdb
import pytest

from mini_lakehouse.dbt_runtime import check_driver, run_dbt

pytestmark = pytest.mark.integration


def test_dbt_runs_the_same_duckdb_as_python(test_settings):  # the version guard
    check_driver()
    out = run_dbt(["show", "--inline", "select version() as duckdb_version"], test_settings)
    assert out.returncode == 0, out.stdout
    assert f"v{duckdb.__version__}" in out.stdout
