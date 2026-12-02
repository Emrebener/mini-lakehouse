import pytest

from mini_lakehouse.lakehouse import latest_snapshot_id
from mini_lakehouse.maintenance import compact, needs_compaction
from tests.support.ghcn_fixture import BASE, CHANGED_2025, write_year

from .conftest import sync_year

pytestmark = pytest.mark.integration
T = "lake.raw.ghcn_daily"


def test_compaction_keeps_the_rows_and_removes_delete_files(lake, src, tmp_path):
    con = lake
    sync_year(con, src, 2025)
    for rows in (CHANGED_2025, BASE[2025], CHANGED_2025):
        write_year(tmp_path, 2025, rows)
        sync_year(con, src, 2025)
    before = con.execute(f"SELECT * FROM {T} ORDER BY ALL").fetchall()
    assert needs_compaction(con, T, max_delete_files=1)
    result = compact(con, T, force=True)
    assert result.delete_files_before >= 1 and result.data_files_after >= 1
    assert con.execute(
        f"SELECT count(*) FROM iceberg_files({T}) WHERE content <> 0"
    ).fetchone() == (0,)
    assert con.execute(f"SELECT * FROM {T} ORDER BY ALL").fetchall() == before


def test_nothing_happens_below_the_threshold(lake, src):
    con = lake
    snapshot = sync_year(con, src, 2025).snapshot_id
    assert compact(con, T) is None
    assert latest_snapshot_id(con, T) == snapshot
