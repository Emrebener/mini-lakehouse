"""The climate job on the fixture: Spark's station_month against dbt's fct_station_month, a rerun
that writes nothing, a changed year followed row by row, the refusal without RAW, and the
refusal of a source that would empty a table.

Source and target are both the test warehouse. Each `climate` call is a Spark run of about 30 s.
The tests that leave RAW as BASE wrote it come first and share one load, one dbt build and one
first run of the job (the module-scoped fixture `first_run`), in file order. The tests that change
RAW come after them: `built` empties the warehouse first (the `lake` fixture), so a test that
uses it must not come before a test that uses `first_run`.
"""

import dataclasses

import pytest

from mini_lakehouse import catalog
from mini_lakehouse.climate_check import CLIMATE_CATALOG, differing_station_months
from mini_lakehouse.lakehouse import attach, connect, latest_snapshot_id
from mini_lakehouse.reclaim import purge_tables
from mini_lakehouse.spark_runtime import SparkJobFailed, climate
from tests.support.ghcn_fixture import CHANGED_2025, A, B, make_source, write_year

from .conftest import build, load_raw, sync_year

pytestmark = [pytest.mark.integration, pytest.mark.spark]

MONTH, NORMAL = "lake.climate.station_month", "lake.climate.station_normal"


class AnyInt:
    """Equal to any int: a snapshot ID, which a test cannot know beforehand."""

    def __eq__(self, other):
        return isinstance(other, int) and not isinstance(other, bool)

    def __repr__(self):
        return "ANY_INT"


ANY_INT = AnyInt()


def table_format(con, table: str) -> dict:
    """What DuckDB reads of a table's layout: its partition fields as (transform, column), its
    format version and its MERGE mode. Of the catalog's load-table response only the format
    version is selected: the response also holds vended credentials."""
    partitioned_by = con.execute(
        f"SELECT transform, source_column FROM iceberg_partition_specs({table}) "
        "WHERE is_default AND field_id IS NOT NULL ORDER BY field_id"
    ).fetchall()
    version = con.execute(
        f'SELECT metadata."format-version"::INTEGER FROM iceberg_load_table_response({table})'
    ).fetchone()[0]
    properties = dict(con.execute(f"SELECT * FROM iceberg_table_properties({table})").fetchall())
    return {
        "partitioned_by": partitioned_by,
        "format_version": version,
        "merge_mode": properties.get("write.merge.mode"),
    }


def run_climate(settings, **kw) -> dict:
    """The climate job from the test warehouse into itself, with the normals of 2024 to 2025."""
    return climate(
        settings,
        source=settings.warehouse,
        target=settings.warehouse,
        normal_period=(2024, 2025),
        **kw,
    )


@pytest.fixture(scope="module")
def first_run(test_settings, tmp_path_factory):
    """RAW loaded from BASE into the emptied warehouse, dbt's models built, and the job run once;
    returns that run's result. For the tests that do not change RAW."""
    # The session's warehouse is the climate job's target too, which purge_tables refuses.
    purge_tables(test_settings, wait=False, allow_main=True)
    con = connect(test_settings)
    try:
        load_raw(con, make_source(tmp_path_factory.mktemp("climate")))
    finally:
        con.close()
    build(test_settings, "staging", "marts")
    return run_climate(test_settings)


@pytest.fixture
def built(lake, src, test_settings):
    """RAW loaded from BASE into the emptied warehouse and dbt's models built; returns a
    callable that runs the climate job (run_climate). For the tests that change RAW."""
    load_raw(lake, src)
    build(test_settings, "staging", "marts")
    return lambda **kw: run_climate(test_settings, **kw)


def test_the_test_settings_keep_the_climate_job_in_the_test_warehouse(test_settings):
    # So that climate(test_settings) without a source and a target never reads lakehouse_full or
    # writes lakehouse_climate.
    assert test_settings.climate_source == test_settings.warehouse
    assert test_settings.climate_warehouse == test_settings.warehouse


def test_station_month_equals_dbts_month_fact(first_run, test_settings, connect_fresh):
    result = first_run
    assert result["source_rows"] == 10  # BASE's rows in raw.ghcn_daily
    assert result["tables"]["station_month"] == {
        "created": True,
        "rows": 4,
        "inserted": 4,
        "updated": 0,
        "deleted": 0,
        "snapshot_id": ANY_INT,
    }
    assert result["tables"]["station_normal"] == {
        "created": True,
        "rows": 2,
        "inserted": 2,
        "updated": 0,
        "deleted": 0,
        "snapshot_id": ANY_INT,
    }
    c = connect_fresh()
    # The year partition, and the format and MERGE mode that DuckDB was tested on, pinned.
    pinned = {"format_version": 2, "merge_mode": "copy-on-write"}
    assert table_format(c, MONTH) == pinned | {"partitioned_by": [("year", "month_start")]}
    assert table_format(c, NORMAL) == pinned | {"partitioned_by": []}
    assert differing_station_months(c, MONTH, "lake.marts.fct_station_month") == 0
    # As `make climate-check` reads it: Spark's table through a second attached catalog.
    attach(c, test_settings.climate_warehouse, CLIMATE_CATALOG, test_settings)
    spark_table = f"{CLIMATE_CATALOG}.climate.station_month"
    assert differing_station_months(c, spark_table, "lake.marts.fct_station_month") == 0
    # January, for A and for B
    assert c.execute(f"SELECT count(*) FROM {NORMAL}").fetchone() == (2,)


def test_an_unchanged_rerun_writes_no_snapshot(first_run, test_settings, connect_fresh):
    heads = [latest_snapshot_id(connect_fresh(), t) for t in (MONTH, NORMAL)]
    again = run_climate(test_settings)
    nothing = {"created": False, "inserted": 0, "updated": 0, "deleted": 0, "snapshot_id": None}
    assert again["tables"]["station_month"] == nothing | {"rows": 4}
    assert again["tables"]["station_normal"] == nothing | {"rows": 2}
    assert [latest_snapshot_id(connect_fresh(), t) for t in (MONTH, NORMAL)] == heads


def test_months_only_into_another_namespace(first_run, test_settings, connect_fresh):
    result = run_climate(test_settings, namespace="climate_check", months_only=True)
    assert list(result["tables"]) == ["station_month"]
    assert "plan" not in result  # only with explain
    assert connect_fresh().execute(
        "SELECT count(*) FROM lake.climate_check.station_month"
    ).fetchone() == (4,)


def test_the_plan_of_the_monthly_query_is_in_the_result_when_asked(first_run, test_settings):
    result = run_climate(test_settings, namespace="climate_check", months_only=True, explain=True)
    plan = result["plan"]
    # RAW read through the catalog `source`, then a shuffle for the station-days and one for the
    # station-months.
    assert "BatchScan source.raw.ghcn_daily" in plan
    assert plan.count("Exchange hashpartitioning") == 2


def test_the_comparison_notices_a_difference(first_run, con, connect_fresh):
    # It changes Spark's table, so it is the last test to use `first_run`.
    con.execute(
        f"UPDATE {MONTH} SET days_with_tmax = days_with_tmax + 1 "
        f"WHERE station_id = '{A}' AND month_start = DATE '2024-01-01'"
    )
    con.execute(f"DELETE FROM {MONTH} WHERE station_id = '{B}' AND month_start = DATE '2025-01-01'")
    assert differing_station_months(connect_fresh(), MONTH, "lake.marts.fct_station_month") == 2


def test_a_changed_year_is_followed_row_by_row(
    built, lake, src, test_settings, tmp_path, connect_fresh
):
    built()
    write_year(tmp_path, 2025, CHANGED_2025)  # A's TMAX corrected and a new day; B's month gone
    sync_year(lake, src, 2025)
    build(test_settings, "staging", "marts")
    # A row lost from Spark's table, here deleted by DuckDB, comes back through the INSERT.
    lake.execute(
        f"DELETE FROM {MONTH} WHERE station_id = '{A}' AND month_start = DATE '2024-01-01'"
    )
    tables = built()["tables"]
    month = tables["station_month"]
    assert (month["inserted"], month["updated"], month["deleted"]) == (1, 1, 1)
    assert month["rows"] == 3 and month["snapshot_id"] == ANY_INT
    assert differing_station_months(connect_fresh(), MONTH, "lake.marts.fct_station_month") == 0
    # The normals come from station_month as just merged: A's January has a new TMAX and a TMIN,
    # B's lost its precipitation.
    normal = tables["station_normal"]
    assert (normal["inserted"], normal["updated"], normal["deleted"]) == (0, 2, 0)


def test_a_source_that_would_empty_a_table_is_refused_unless_allowed(
    built, lake, test_settings, connect_fresh
):
    built()
    heads = [latest_snapshot_id(connect_fresh(), t) for t in (MONTH, NORMAL)]
    # A source that lost 2024, as a wrong or truncated one might: half the station-months go.
    lake.execute("DELETE FROM lake.raw.ghcn_daily WHERE obs_date < DATE '2025-01-01'")
    # The session's settings allow any share, for the sync tests; this test uses the default.
    guarded = dataclasses.replace(test_settings, max_delete_share=0.05)

    def run(**kw):
        return climate(
            guarded,
            source=guarded.warehouse,
            target=guarded.warehouse,
            normal_period=(2024, 2025),
            **kw,
        )

    refused = r"Refused: lake\.climate\.station_month: 2 of 4 rows would be deleted \(guard: 5%\)"
    with pytest.raises(SparkJobFailed, match=refused):
        run()
    assert [latest_snapshot_id(connect_fresh(), t) for t in (MONTH, NORMAL)] == heads
    month = run(allow_mass_delete=True)["tables"]["station_month"]
    assert (month["deleted"], month["rows"]) == (2, 2)


def test_a_source_without_raw_fails_and_writes_nothing(lake, test_settings):
    # The job's own refusal, not a stack trace that names the table.
    with pytest.raises(SparkJobFailed, match="Refused: there is no table source.raw.ghcn_daily"):
        climate(test_settings, source=test_settings.warehouse, target=test_settings.warehouse)
    assert "climate" not in catalog.namespaces(test_settings)
