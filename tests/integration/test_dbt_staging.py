import pytest

from mini_lakehouse.lakehouse import connect, latest_snapshot_id
from mini_lakehouse.sync import sync_table
from mini_lakehouse.tables import GHCN_STATIONS
from tests.support.ghcn_fixture import CHANGED_2025, write_year

from .conftest import build, load_raw, sync_year

pytestmark = pytest.mark.integration

OBS, STA = "lake.staging.stg_ghcn__observations", "lake.staging.stg_ghcn__stations"
ELE = "lake.staging.stg_ghcn__elements"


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
        f"SELECT count(*) FROM {ELE} WHERE element IN ('TMAX','TMIN','PRCP','SNOW','SNWD')"
    ).fetchone() == (5,)


def test_second_build_without_changes_writes_nothing(lake, src, test_settings):
    load_raw(lake, src)
    build(test_settings, "staging")
    before = {t: latest_snapshot_id(connect(test_settings), t) for t in (OBS, STA, ELE)}
    build(test_settings, "staging")
    assert {t: latest_snapshot_id(connect(test_settings), t) for t in (OBS, STA, ELE)} == before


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


def test_updated_at_is_utc_wall_time_whatever_the_dbt_process_zone(
    lake, src, test_settings, monkeypatch
):
    """dbt stores RAW's TIMESTAMPTZ as a TIMESTAMP without zone. It must hold UTC wall time: if it
    held the dbt process's local time, the watermark would shift whenever that zone changes (a
    different TZ, or the hour that repeats when DST ends), and rows could be skipped."""
    load_raw(lake, src)
    monkeypatch.setenv("TZ", "America/New_York")  # the caller's zone; dbt_env sets TZ=UTC
    build(test_settings, "staging")
    pairs = (
        connect(test_settings)
        .execute(
            f"SELECT s._updated_at, timezone('UTC', r._updated_at) FROM {OBS} AS s "
            "JOIN lake.raw.ghcn_daily AS r USING (station_id, obs_date, element)"
        )
        .fetchall()
    )
    assert len(pairs) == 10
    assert pairs == [(utc, utc) for _, utc in pairs]


def test_changed_station_name_writes_one_row(lake, src, test_settings, tmp_path):
    load_raw(lake, src)
    build(test_settings, "staging")
    query = f"SELECT * FROM {STA} ORDER BY station_id"
    before_rows = connect(test_settings).execute(query).fetchall()
    before = {t: latest_snapshot_id(connect(test_settings), t) for t in (OBS, STA, ELE)}

    stations = tmp_path / "ghcnd-stations.txt"
    text = stations.read_text()
    assert "ST JOHNS COOLIDGE FLD" in text
    stations.write_text(text.replace("ST JOHNS COOLIDGE FLD", "ST JOHNS RENAMED FLD"))
    sync_table(
        lake,
        GHCN_STATIONS,
        source_sql=src.stations_sql(),
        scope=None,
        label="stations",
        max_delete_share=1.0,
    )
    build(test_settings, "staging")

    c = connect(test_settings)
    after = {t: latest_snapshot_id(c, t) for t in (OBS, STA, ELE)}
    assert after[OBS] == before[OBS] and after[ELE] == before[ELE]
    assert after[STA] != before[STA]
    snapshots = c.execute(f"SELECT count(*) FROM iceberg_snapshots({STA})").fetchone()
    assert snapshots == (2,)
    after_rows = c.execute(query).fetchall()
    changed = [(b, a) for b, a in zip(before_rows, after_rows, strict=True) if b != a]
    assert len(changed) == 1
    assert changed[0][0][1] == "ST JOHNS COOLIDGE FLD"
    assert changed[0][1][1] == "ST JOHNS RENAMED FLD"
