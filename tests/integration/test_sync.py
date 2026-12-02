from datetime import UTC, datetime

import pytest

from mini_lakehouse.changes import SourceError
from mini_lakehouse.lakehouse import latest_snapshot_id
from mini_lakehouse.sync import DeleteGuardError, sync_table
from mini_lakehouse.tables import GHCN_STATIONS
from tests.support.ghcn_fixture import BASE, CHANGED_2025, write_year

from .conftest import sync_year

pytestmark = pytest.mark.integration
T = "lake.raw.ghcn_daily"


@pytest.fixture(autouse=True)
def _empty_lake(lake):
    """Each test starts from an empty warehouse."""


def test_first_load_inserts_everything(con, src):
    r = sync_year(con, src, 2025)
    assert (r.inserted, r.updated, r.deleted, r.source_rows, r.live_rows) == (4, 0, 0, 4, 4)
    assert r.snapshot_id == latest_snapshot_id(con, T)


def test_unchanged_source_writes_nothing(con, src):  # success criterion 3
    first = sync_year(con, src, 2025)
    again = sync_year(con, src, 2025)
    assert (again.inserted, again.updated, again.deleted, again.snapshot_id) == (0, 0, 0, None)
    assert latest_snapshot_id(con, T) == first.snapshot_id


def test_changed_source_writes_only_the_differences(con, src, tmp_path):
    sync_year(con, src, 2024)
    sync_year(con, src, 2025)
    write_year(tmp_path, 2025, CHANGED_2025)
    stamp = datetime(2030, 1, 1, tzinfo=UTC)
    r = sync_year(con, src, 2025, now=stamp)
    assert (r.inserted, r.updated, r.deleted, r.live_rows) == (1, 1, 2, 3)
    touched = con.execute(
        f"SELECT station_id, element, data_value, _deleted_at IS NOT NULL FROM {T} "
        "WHERE _updated_at = ? ORDER BY ALL",
        [stamp],
    ).fetchall()
    assert touched == [
        ("ACW00011604", "TMAX", 305, False),
        ("ACW00011604", "TMIN", 210, False),
        ("AE000041196", "PRCP", 0, True),
        ("AE000041196", "SNOW", 5, True),
    ]
    assert con.execute(
        f"SELECT count(*) FROM {T} WHERE year(obs_date) = 2024 AND _updated_at = ?", [stamp]
    ).fetchone() == (0,)


def test_withdrawn_row_comes_back(con, src, tmp_path):
    sync_year(con, src, 2025)
    write_year(tmp_path, 2025, CHANGED_2025)
    sync_year(con, src, 2025)
    write_year(tmp_path, 2025, BASE[2025])
    r = sync_year(con, src, 2025)
    # TMAX back to 300, PRCP and SNOW restored, TMIN withdrawn
    assert (r.inserted, r.updated, r.deleted) == (0, 3, 1)
    assert con.execute(f"SELECT count(*) FROM {T} WHERE _deleted_at IS NULL").fetchone() == (4,)


def test_guard_stops_a_truncated_source(con, src, tmp_path):
    first = sync_year(con, src, 2025)
    write_year(tmp_path, 2025, BASE[2025][:1])
    with pytest.raises(DeleteGuardError):
        sync_year(con, src, 2025, max_delete_share=0.05)
    assert latest_snapshot_id(con, T) == first.snapshot_id
    assert sync_year(con, src, 2025, max_delete_share=0.05, allow_mass_delete=True).deleted == 3


def test_bad_source_writes_nothing(con, src):
    first = sync_year(con, src, 2025)
    with pytest.raises(SourceError):
        sync_year(con, src, 2031)
    assert latest_snapshot_id(con, T) == first.snapshot_id


def test_reference_tables(con, src):
    def stations():
        return sync_table(
            con,
            GHCN_STATIONS,
            source_sql=src.stations_sql(),
            scope=None,
            label="stations",
            max_delete_share=1.0,
        )

    r = stations()
    assert (r.inserted, r.live_rows) == (5, 5)
    assert stations().snapshot_id is None
