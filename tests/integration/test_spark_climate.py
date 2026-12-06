"""The climate job on the fixture: Spark's station_month against dbt's fct_station_month, a rerun
that writes nothing, a changed year followed row by row, and the refusal without RAW.

Source and target are both the test warehouse. Each `climate` call is a Spark run of about 30 s.
"""

import pytest

from mini_lakehouse import catalog
from mini_lakehouse.climate_check import differing_station_months
from mini_lakehouse.lakehouse import latest_snapshot_id
from mini_lakehouse.spark_runtime import SparkJobFailed, climate
from tests.support.ghcn_fixture import CHANGED_2025, A, B, write_year

from .conftest import build, load_raw, sync_year

pytestmark = pytest.mark.integration

MONTH, NORMAL = "lake.climate.station_month", "lake.climate.station_normal"


class AnyInt:
    """Equal to any int: a snapshot ID, which a test cannot know beforehand."""

    def __eq__(self, other):
        return isinstance(other, int) and not isinstance(other, bool)

    def __repr__(self):
        return "ANY_INT"


ANY_INT = AnyInt()


@pytest.fixture
def built(lake, src, test_settings):
    """RAW loaded from BASE and dbt's models built; returns a callable that runs the climate job
    from the test warehouse into itself, with the normals of 2024 to 2025."""
    load_raw(lake, src)
    build(test_settings, "staging", "marts")
    return lambda **kw: climate(
        test_settings,
        source=test_settings.warehouse,
        target=test_settings.warehouse,
        normal_period=(2024, 2025),
        **kw,
    )


def test_station_month_equals_dbts_month_fact(built, connect_fresh):
    result = built()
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
    assert differing_station_months(c, MONTH, "lake.marts.fct_station_month") == 0
    # January, for A and for B
    assert c.execute(f"SELECT count(*) FROM {NORMAL}").fetchone() == (2,)


def test_an_unchanged_rerun_writes_no_snapshot(built, connect_fresh):
    built()
    heads = [latest_snapshot_id(connect_fresh(), t) for t in (MONTH, NORMAL)]
    again = built()
    nothing = {"created": False, "inserted": 0, "updated": 0, "deleted": 0, "snapshot_id": None}
    assert again["tables"]["station_month"] == nothing | {"rows": 4}
    assert again["tables"]["station_normal"] == nothing | {"rows": 2}
    assert [latest_snapshot_id(connect_fresh(), t) for t in (MONTH, NORMAL)] == heads


def test_a_changed_year_is_followed_row_by_row(
    built, lake, src, test_settings, tmp_path, connect_fresh
):
    built()
    write_year(tmp_path, 2025, CHANGED_2025)  # A's TMAX corrected and a new day; B's month gone
    sync_year(lake, src, 2025)
    build(test_settings, "staging", "marts")
    tables = built()["tables"]
    month = tables["station_month"]
    assert (month["inserted"], month["updated"], month["deleted"]) == (0, 1, 1)
    assert month["rows"] == 3 and month["snapshot_id"] == ANY_INT
    assert differing_station_months(connect_fresh(), MONTH, "lake.marts.fct_station_month") == 0
    # The normals come from station_month as just merged: A's January has a new TMAX and a TMIN,
    # B's lost its precipitation.
    normal = tables["station_normal"]
    assert (normal["inserted"], normal["updated"], normal["deleted"]) == (0, 2, 0)


def test_months_only_into_another_namespace(built, connect_fresh):
    result = built(namespace="climate_check", months_only=True)
    assert list(result["tables"]) == ["station_month"]
    assert connect_fresh().execute(
        "SELECT count(*) FROM lake.climate_check.station_month"
    ).fetchone() == (4,)


def test_a_source_without_raw_fails_and_writes_nothing(lake, test_settings):
    # The job's own refusal, not a stack trace that names the table.
    with pytest.raises(SparkJobFailed, match="Refused: there is no table source.raw.ghcn_daily"):
        climate(test_settings, source=test_settings.warehouse, target=test_settings.warehouse)
    assert "climate" not in catalog.namespaces(test_settings)


def test_the_comparison_notices_a_difference(built, lake, connect_fresh):
    built()
    lake.execute(
        f"UPDATE {MONTH} SET days_with_tmax = days_with_tmax + 1 "
        f"WHERE station_id = '{A}' AND month_start = DATE '2024-01-01'"
    )
    lake.execute(
        f"DELETE FROM {MONTH} WHERE station_id = '{B}' AND month_start = DATE '2025-01-01'"
    )
    assert differing_station_months(connect_fresh(), MONTH, "lake.marts.fct_station_month") == 2
