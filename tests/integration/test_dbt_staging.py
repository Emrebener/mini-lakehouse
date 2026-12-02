import pytest

from mini_lakehouse.lakehouse import connect, latest_snapshot_id
from tests.support.ghcn_fixture import CHANGED_2025, write_year

from .conftest import build, load_raw, sync_year

pytestmark = pytest.mark.integration

OBS, STA = "lake.staging.stg_ghcn__observations", "lake.staging.stg_ghcn__stations"


def test_first_build(lake, src, test_settings):
    load_raw(lake, src)
    build(test_settings, "staging")
    c = connect(test_settings)
    assert c.execute(
        f"SELECT count(*), count(*) FILTER (WHERE passed_quality_check) FROM {OBS}"
    ).fetchone() == (10, 9)
    assert c.execute(
        f"SELECT country_name, state_name, elevation_m FROM {STA} WHERE station_id = 'USW00094728'"
    ).fetchone()[:2] == ("United States", "NEW YORK")
    assert c.execute(
        "SELECT count(*) FROM lake.staging.ghcn_elements "
        "WHERE element IN ('TMAX','TMIN','PRCP','SNOW','SNWD')"
    ).fetchone() == (5,)


def test_second_build_without_changes_writes_nothing(lake, src, test_settings):
    load_raw(lake, src)
    build(test_settings, "staging")
    before = {t: latest_snapshot_id(connect(test_settings), t) for t in (OBS, STA)}
    build(test_settings, "staging")
    assert {t: latest_snapshot_id(connect(test_settings), t) for t in (OBS, STA)} == before


def test_changes_and_deletions_arrive(lake, src, test_settings, tmp_path):
    load_raw(lake, src)
    build(test_settings, "staging")
    write_year(tmp_path, 2025, CHANGED_2025)
    sync_year(lake, src, 2025)
    build(test_settings, "staging")
    rows = (
        connect(test_settings)
        .execute(
            f"SELECT station_id, element, value, is_deleted FROM {OBS} "
            "WHERE year(obs_date) = 2025 ORDER BY ALL"
        )
        .fetchall()
    )
    assert rows == [
        ("ACW00011604", "TMAX", 305, False),
        ("ACW00011604", "TMIN", 210, False),
        ("AE000041196", "PRCP", 0, True),
        ("AE000041196", "SNOW", 5, True),
        ("AE000041196", "TAVG", 200, False),
    ]
