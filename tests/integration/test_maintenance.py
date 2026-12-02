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


def test_single_file_partitions_cannot_be_merged_so_they_do_not_trigger(lake):
    con = lake
    con.execute("CREATE SCHEMA lake.maint")
    con.execute("CREATE TABLE lake.maint.by_year (d DATE, v INT)")
    con.execute("ALTER TABLE lake.maint.by_year SET PARTITIONED BY (year(d))")
    for year in range(2000, 2025):
        con.execute(f"INSERT INTO lake.maint.by_year VALUES ('{year}-01-01', 1)")
    table = "lake.maint.by_year"
    # 25 small files, one per partition: a rewrite has nothing to merge.
    assert not needs_compaction(con, table, max_small_files=20)

    for year in range(2000, 2011):
        con.execute(f"INSERT INTO {table} VALUES ('{year}-02-01', 2)")
    # 11 partitions now hold two small files each: 22 mergeable files.
    assert needs_compaction(con, table, max_small_files=20)


def test_an_unpartitioned_table_counts_as_one_partition(lake):
    # iceberg_files has no `partition` column for a table without partitions (fct_station_month).
    con = lake
    con.execute("CREATE SCHEMA lake.maint")
    table = "lake.maint.flat"
    con.execute(f"CREATE TABLE {table} (v INT)")
    con.execute(f"INSERT INTO {table} VALUES (1)")
    assert not needs_compaction(con, table, max_small_files=0)  # one file: nothing to merge

    for v in range(2, 23):
        con.execute(f"INSERT INTO {table} VALUES ({v})")
    # 22 small files in the table's single partition, all mergeable.
    assert needs_compaction(con, table, max_small_files=20)
    result = compact(con, table, force=True)
    assert result.data_files_before == 22 and result.data_files_after == 1
    assert con.execute(f"SELECT count(*), sum(v) FROM {table}").fetchone() == (22, 253)
