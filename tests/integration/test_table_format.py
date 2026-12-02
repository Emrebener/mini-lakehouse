"""Iceberg table-format behaviour the project relies on (success criterion 6)."""

import duckdb
import pytest

from mini_lakehouse.lakehouse import latest_snapshot_id
from tests.support.ghcn_fixture import CHANGED_2025, write_year

from .conftest import sync_year

pytestmark = pytest.mark.integration
T = "lake.raw.ghcn_daily"


@pytest.fixture(autouse=True)
def _empty_lake(lake):
    """Each test starts from an empty warehouse."""


def test_failed_write_leaves_the_table_unchanged(con, src, connect_fresh):
    before = sync_year(con, src, 2025).snapshot_id
    con.execute("BEGIN")
    con.execute(f"DELETE FROM {T}")
    with pytest.raises(duckdb.Error):
        con.execute(f"INSERT INTO {T} SELECT * FROM no_such_table")
    con.execute("ROLLBACK")
    assert latest_snapshot_id(con, T) == before
    assert connect_fresh().execute(f"SELECT count(*) FROM {T}").fetchone() == (4,)


def test_old_version_stays_readable(con, src, tmp_path):
    before = sync_year(con, src, 2025).snapshot_id
    write_year(tmp_path, 2025, CHANGED_2025)
    sync_year(con, src, 2025)
    old = con.execute(
        f"SELECT data_value FROM {T} AT (VERSION => {before}) WHERE element = 'TMAX'"
    ).fetchone()
    new = con.execute(f"SELECT data_value FROM {T} WHERE element = 'TMAX'").fetchone()
    assert (old, new) == ((300,), (305,))


def test_a_column_can_be_added(con, src):
    before = sync_year(con, src, 2025).snapshot_id
    con.execute(f"ALTER TABLE {T} ADD COLUMN note VARCHAR")
    con.execute(f"UPDATE {T} SET note = 'checked' WHERE element = 'TMAX'")
    assert con.execute(f"SELECT count(*) FROM {T} WHERE note IS NULL").fetchone() == (3,)
    old_columns = [
        d[0] for d in con.execute(f"SELECT * FROM {T} AT (VERSION => {before}) LIMIT 0").description
    ]
    assert "note" not in old_columns


def test_rows_can_be_updated_and_deleted(con, src):
    sync_year(con, src, 2025)
    con.execute(f"UPDATE {T} SET m_flag = 'Z' WHERE element = 'SNOW'")
    con.execute(f"DELETE FROM {T} WHERE element = 'TAVG'")
    assert con.execute(f"SELECT count(*), count(m_flag) FROM {T}").fetchone() == (3, 1)


def test_daily_table_is_partitioned_by_year_of_obs_date(con, src):
    sync_year(con, src, 2025)
    specs = con.execute(f"SELECT * FROM iceberg_partition_specs({T})").fetchall()
    assert [(row[4], row[6]) for row in specs] == [("year", "obs_date")]
