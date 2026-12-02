from datetime import date

import pytest
from pytest import approx

from mini_lakehouse.lakehouse import connect, latest_snapshot_id
from mini_lakehouse.sync import sync_table
from mini_lakehouse.tables import GHCN_STATIONS
from tests.support.ghcn_fixture import BASE, CHANGED_2025, write_year

from .conftest import build, load_raw, sync_year

pytestmark = pytest.mark.integration

DAILY, MONTH = "lake.marts.fct_daily_weather", "lake.marts.fct_station_month"
STATION, ELEMENT = "lake.marts.dim_station", "lake.marts.dim_element"
MARTS = (STATION, ELEMENT, DAILY, MONTH)
A, B = "ACW00011604", "AE000041196"


def daily(c):
    return c.execute(
        f"SELECT station_id, obs_date, tmax_c, tmin_c, prcp_mm, snow_mm FROM {DAILY} ORDER BY 1, 2"
    ).fetchall()


def rows_approx(rows):
    return [approx(row) for row in rows]


def snapshots(test_settings):
    c = connect(test_settings)
    return {t: latest_snapshot_id(c, t) for t in MARTS}


def sequence_numbers(test_settings):
    c = connect(test_settings)
    return {
        t: c.execute(f"SELECT max(sequence_number) FROM iceberg_snapshots({t})").fetchone()[0]
        for t in MARTS
    }


def rows_written_since(c, sequences):
    """Data rows each mart has written after the given snapshot sequence numbers. A tombstone
    counts: the merge writes it and the post-hook then deletes it."""
    return {
        t: c.execute(
            f"SELECT coalesce(sum(record_count), 0) FROM iceberg_metadata({t}) "
            f"WHERE status = 'ADDED' AND content = 'DATA' AND manifest_sequence_number > {seq}"
        ).fetchone()[0]
        for t, seq in sequences.items()
    }


def assert_no_tombstones(c):
    for table in MARTS:
        assert c.execute(f"SELECT count(*) FROM {table} WHERE _is_deleted").fetchone() == (0,)


def test_first_build(lake, src, test_settings):
    load_raw(lake, src)
    build(test_settings, "staging", "marts")
    c = connect(test_settings)
    assert daily(c) == rows_approx(
        [
            (A, date(2024, 1, 1), 28.9, 23.3, 1.2, None),
            (A, date(2024, 1, 2), 29.1, None, None, None),
            (A, date(2025, 1, 1), 30.0, None, None, None),
            (B, date(2024, 1, 1), 25.0, None, None, None),  # TMIN failed NOAA's check
            (B, date(2025, 1, 1), None, None, 0.0, 5),  # 2025-01-02 has only TAVG: no row
        ]
    )
    month = c.execute(
        f"SELECT avg_tmax_c, avg_tmin_c, total_prcp_mm, days_with_tmax FROM {MONTH} "
        f"WHERE station_id = '{A}' AND month_start = DATE '2024-01-01'"
    ).fetchone()
    assert month == approx((29.0, 23.3, 1.2, 2))
    snow = c.execute(
        f"SELECT total_snow_mm, days_with_snow FROM {MONTH} "
        f"WHERE station_id = '{B}' AND month_start = DATE '2025-01-01'"
    ).fetchone()
    assert snow == (5, 1)
    assert c.execute(f"SELECT count(*) FROM {MONTH}").fetchone() == (4,)
    assert c.execute(f"SELECT count(*) FROM {STATION}").fetchone() == (5,)
    assert c.execute(f"SELECT count(*) FROM {ELEMENT}").fetchone()[0] >= 5
    # A first build is one insert per mart: no tombstone was written and then deleted.
    for table in MARTS:
        assert c.execute(f"SELECT count(*) FROM iceberg_snapshots({table})").fetchone() == (1,)
    assert_no_tombstones(c)


def test_second_build_without_changes_writes_no_rows(lake, src, test_settings):
    load_raw(lake, src)
    build(test_settings, "staging", "marts")

    def files():
        return (
            connect(test_settings)
            .execute(f"SELECT count(*) FROM iceberg_files({DAILY})")
            .fetchone()
        )

    files_before, before = files(), snapshots(test_settings)
    build(test_settings, "staging", "marts")
    assert files() == files_before
    assert snapshots(test_settings) == before


def test_marts_follow_changes_and_deletions(lake, src, test_settings, tmp_path):
    load_raw(lake, src)
    build(test_settings, "staging", "marts")
    before = sequence_numbers(test_settings)
    write_year(tmp_path, 2025, CHANGED_2025)
    sync_year(lake, src, 2025)
    build(test_settings, "staging", "marts")
    c = connect(test_settings)
    # Daily: A's corrected day, A's new day, B's vanished day (a tombstone).
    # Month: A's January 2025, B's vanished January 2025 (a tombstone). No dimension changed.
    assert rows_written_since(c, before) == {STATION: 0, ELEMENT: 0, DAILY: 3, MONTH: 2}
    assert [r for r in daily(c) if r[1].year == 2025] == rows_approx(
        [
            (A, date(2025, 1, 1), 30.5, None, None, None),
            (A, date(2025, 1, 3), None, 21.0, None, None),
        ]
    )
    assert c.execute(
        f"SELECT station_id FROM {MONTH} WHERE month_start = DATE '2025-01-01'"
    ).fetchall() == [(A,)]
    month = c.execute(
        f"SELECT avg_tmax_c, avg_tmin_c FROM {MONTH} "
        f"WHERE station_id = '{A}' AND month_start = DATE '2025-01-01'"
    ).fetchone()
    assert month == approx((30.5, 21.0))
    assert_no_tombstones(c)


def test_a_value_that_newly_fails_the_quality_check_leaves_the_marts(
    lake, src, test_settings, tmp_path
):
    """NOAA's real 2026-12-01 change in miniature (docs/measurements.md): an increment flags one
    value of a station-day that keeps its other values. Here A's 2024-01-01 TMIN gets flag G, and
    nothing else in 2024 changes."""
    load_raw(lake, src)
    build(test_settings, "staging", "marts")
    before = sequence_numbers(test_settings)
    flagged = [
        (s, d, e, v, "G") if (s, d, e) == (A, "20240101", "TMIN") else (s, d, e, v, q)
        for s, d, e, v, q in BASE[2024]
    ]
    write_year(tmp_path, 2024, flagged)
    changes = sync_year(lake, src, 2024)
    assert (changes.inserted, changes.updated, changes.deleted) == (0, 1, 0)
    build(test_settings, "staging", "marts")
    c = connect(test_settings)
    assert c.execute(
        "SELECT quality_flag, passed_quality_check, is_deleted FROM lake.staging.stg_ghcn__observations "
        f"WHERE station_id = '{A}' AND obs_date = DATE '2024-01-01' AND element = 'TMIN'"
    ).fetchone() == ("G", False, False)
    # The station-day keeps its row: only its minimum temperature is gone.
    assert [r for r in daily(c) if r[:2] == (A, date(2024, 1, 1))] == rows_approx(
        [(A, date(2024, 1, 1), 28.9, None, 1.2, None)]
    )
    month = c.execute(
        f"SELECT avg_tmax_c, avg_tmin_c, total_prcp_mm, days_with_tmax, days_with_tmin "
        f"FROM {MONTH} WHERE station_id = '{A}' AND month_start = DATE '2024-01-01'"
    ).fetchone()
    assert month == approx((29.0, None, 1.2, 2, 0))
    # One row rewritten in each fact, none in the dimensions.
    assert rows_written_since(c, before) == {STATION: 0, ELEMENT: 0, DAILY: 1, MONTH: 1}
    assert_no_tombstones(c)


def test_a_withdrawn_station_leaves_the_dimension(lake, src, test_settings, tmp_path):
    load_raw(lake, src)
    build(test_settings, "staging", "marts")
    before = sequence_numbers(test_settings)
    stations = tmp_path / "ghcnd-stations.txt"
    lines = stations.read_text().splitlines(keepends=True)
    stations.write_text("".join(line for line in lines if not line.startswith("ACW00011647")))
    sync_table(
        lake,
        GHCN_STATIONS,
        source_sql=src.stations_sql(),
        scope=None,
        label="stations",
        max_delete_share=1.0,
    )
    build(test_settings, "staging", "marts")
    c = connect(test_settings)
    assert c.execute(
        f"SELECT count(*) FROM {STATION} WHERE station_id = 'ACW00011647'"
    ).fetchone() == (0,)
    assert c.execute(f"SELECT count(*) FROM {STATION}").fetchone() == (4,)
    # Only the station's tombstone was written; the facts and dim_element are untouched.
    assert rows_written_since(c, before) == {STATION: 1, ELEMENT: 0, DAILY: 0, MONTH: 0}
    assert_no_tombstones(c)


def test_a_build_after_a_deletion_only_change_writes_nothing_again(
    lake, src, test_settings, tmp_path
):
    """R11: B's 2025-01-01 station-day vanishes, and nothing else changes. The daily fact's
    watermark cannot advance (the only new rows are gone), so the next build sees the same
    station-day again; it must not write a tombstone for a row the mart no longer holds."""
    load_raw(lake, src)
    build(test_settings, "staging", "marts")
    before = sequence_numbers(test_settings)
    kept = [r for r in BASE[2025] if not (r[0] == B and r[2] in ("PRCP", "SNOW"))]
    write_year(tmp_path, 2025, kept)
    sync_year(lake, src, 2025)
    build(test_settings, "staging", "marts")
    c = connect(test_settings)
    # One tombstone each: B's 2025-01-01 and B's January 2025.
    assert rows_written_since(c, before) == {STATION: 0, ELEMENT: 0, DAILY: 1, MONTH: 1}
    assert [r[:2] for r in daily(c) if r[0] == B] == [(B, date(2024, 1, 1))]
    assert c.execute(f"SELECT count(*) FROM {MONTH} WHERE station_id = '{B}'").fetchone() == (1,)
    assert_no_tombstones(c)

    after_deletion = snapshots(test_settings)
    build(test_settings, "staging", "marts")
    assert snapshots(test_settings) == after_deletion


# R22: the merge and the post-hook delete commit separately. A run that dies between them leaves
# a tombstone (a row with _is_deleted = true) behind. The next run must not treat it as a live row.


@pytest.mark.parametrize(
    ("table", "key"),
    [
        (STATION, "station_id = 'ACW00011647'"),  # a station without observations
        (ELEMENT, "element = 'TMAX'"),
        (MONTH, f"station_month_id = '{A}|2024-01-01'"),
    ],
)
def test_a_leftover_tombstone_does_not_delete_a_live_row(lake, src, test_settings, table, key):
    """The key was withdrawn and has returned with the same values: the next run must write it
    back as live, not leave it for the delete."""
    load_raw(lake, src)
    build(test_settings, "staging", "marts")
    live = connect(test_settings).execute(f"SELECT * FROM {table} WHERE {key}").fetchall()
    assert len(live) == 1
    connect(test_settings).execute(f"UPDATE {table} SET _is_deleted = true WHERE {key}")
    build(test_settings, "staging", "marts")
    assert connect(test_settings).execute(f"SELECT * FROM {table} WHERE {key}").fetchall() == live


def test_the_month_fact_ignores_a_leftover_daily_tombstone(lake, src, test_settings):
    """B's only January 2025 day is left as a tombstone (as the merge writes it: no values) and
    only the month fact is built next: that month must go, not stay as a row with no values."""
    load_raw(lake, src)
    build(test_settings, "staging", "marts")
    connect(test_settings).execute(
        f"UPDATE {DAILY} SET _is_deleted = true, tmax_c = NULL, tmin_c = NULL, prcp_mm = NULL, "
        f"snow_mm = NULL, snwd_mm = NULL WHERE daily_weather_id = '{B}|2025-01-01'"
    )
    build(test_settings, "fct_station_month")
    month = f"SELECT count(*) FROM {MONTH} WHERE station_month_id = '{B}|2025-01-01'"
    assert connect(test_settings).execute(month).fetchone() == (0,)


def test_dbt_stores_bigint_results_as_32_bit_integers(lake, src, test_settings):
    # dbt-oss 2.0.11 created these BIGINT and HUGEINT expressions as INTEGER columns. GHCN's
    # values fit (largest data_value 99,980; largest monthly snow 3,856 mm on 2024 to 2026), so
    # the models say what is stored. A dbt-oss that keeps BIGINT fails this test.
    load_raw(lake, src)
    build(test_settings, "staging", "marts")
    c = connect(test_settings)
    types = {
        (table, name): kind
        for table in ("lake.staging.stg_ghcn__observations", MONTH)
        for name, kind, *_ in c.execute(f"DESCRIBE {table}").fetchall()
    }
    assert types["lake.staging.stg_ghcn__observations", "value"] == "INTEGER"
    assert types[MONTH, "total_snow_mm"] == "INTEGER"
    assert c.execute("DESCRIBE lake.raw.ghcn_daily").fetchall()[3][:2] == ("data_value", "BIGINT")
