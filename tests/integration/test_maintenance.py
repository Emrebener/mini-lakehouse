import dataclasses

import pytest

from mini_lakehouse import maintenance
from mini_lakehouse.lakehouse import latest_snapshot_id
from mini_lakehouse.maintenance import (
    Thresholds,
    compact,
    compact_all,
    needs_compaction,
    partition_files,
)
from mini_lakehouse.settings import Settings
from tests.support.ghcn_fixture import BASE, CHANGED_2025, write_year

from .conftest import sync_year

pytestmark = pytest.mark.integration
T = "lake.raw.ghcn_daily"
DEFAULTS = Thresholds.from_settings(Settings.from_env())  # 10% deleted, 100 files, 100 small


def limits(**overrides) -> Thresholds:
    return dataclasses.replace(DEFAULTS, **overrides)


def test_compaction_keeps_the_rows_and_removes_delete_files(lake, src, tmp_path):
    con = lake
    sync_year(con, src, 2025)
    for rows in (CHANGED_2025, BASE[2025], CHANGED_2025):
        write_year(tmp_path, 2025, rows)
        sync_year(con, src, 2025)
    before = con.execute(f"SELECT * FROM {T} ORDER BY ALL").fetchall()
    assert needs_compaction(con, T, limits(delete_files=3))  # three merges, three delete files
    result = compact(con, T, force=True)
    assert result.delete_files_before >= 1 and result.data_files_after >= 1
    assert result.delete_files_after == 0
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
    assert not needs_compaction(con, table, limits(small_files=0))

    for year in range(2000, 2011):
        con.execute(f"INSERT INTO {table} VALUES ('{year}-02-01', 2)")
    # 11 partitions now hold two small files each, which a rewrite can merge.
    assert not needs_compaction(con, table, limits(small_files=2))
    assert needs_compaction(con, table, limits(small_files=1))


def test_an_unpartitioned_table_counts_as_one_partition(lake):
    # iceberg_files has no `partition` column for a table without partitions (fct_station_month).
    con = lake
    con.execute("CREATE SCHEMA lake.maint")
    table = "lake.maint.flat"
    con.execute(f"CREATE TABLE {table} (v INT)")
    con.execute(f"INSERT INTO {table} VALUES (1)")
    assert not needs_compaction(con, table, limits(small_files=0))  # one file: nothing to merge

    for v in range(2, 23):
        con.execute(f"INSERT INTO {table} VALUES ({v})")
    # 22 small files in the table's single partition, all mergeable.
    assert needs_compaction(con, table, limits(small_files=20))
    result = compact(con, table, force=True)
    assert result.data_files_before == 22 and result.data_files_after == 1
    assert con.execute(f"SELECT count(*), sum(v) FROM {table}").fetchone() == (22, 253)


def by_year_table(con, files_per_partition: int) -> str:
    """lake.maint.by_year: six year partitions of `files_per_partition` small files each, and
    one DELETE that leaves a delete file in every partition."""
    table = "lake.maint.by_year"
    con.execute("CREATE SCHEMA lake.maint")
    con.execute(f"CREATE TABLE {table} (d DATE, v INT)")
    con.execute(f"ALTER TABLE {table} SET PARTITIONED BY (year(d))")
    for n in range(files_per_partition):
        con.execute(
            f"INSERT INTO {table} SELECT make_date(2000 + y::INT, 1, 1 + {n}), i::INT "
            "FROM range(6) a(y), range(10) b(i)"
        )
    con.execute(f"DELETE FROM {table} WHERE v = 0 AND day(d) = 1")  # the first file of each
    counts = con.execute(
        f"SELECT count(*) FILTER (WHERE content = 0), count(*) FILTER (WHERE content <> 0) "
        f"FROM iceberg_files({table})"
    ).fetchone()
    assert counts == (6 * files_per_partition, 6)
    return table


def run_job(con, monkeypatch, table: str, thresholds: Thresholds = DEFAULTS) -> list[str]:
    """What the weekly job does for `table`: its log lines."""
    monkeypatch.setattr(maintenance, "MAINTAINED", (table,))
    lines: list[str] = []
    compact_all(con, thresholds, log=lines.append)
    return lines


def test_single_file_partitions_keep_their_delete_files_and_report_no_work(lake, monkeypatch):
    # The rewrite merges files within a partition; a lone file is never rewritten in DuckDB
    # 2.0.1, so its delete files cannot be applied and must not trigger a run that does nothing.
    con = lake
    table = by_year_table(con, files_per_partition=1)
    snapshot = latest_snapshot_id(con, table)
    # Each partition has 1 of its 10 rows deleted, and one delete file: both thresholds crossed.
    every_delete = limits(delete_share=0.1, delete_files=1)
    for _ in range(2):
        assert run_job(con, monkeypatch, table, every_delete) == [f"{table}: no compaction needed"]
    assert latest_snapshot_id(con, table) == snapshot


def test_compaction_reports_the_delete_files_left_after_the_rewrite(lake, monkeypatch):
    con = lake
    table = by_year_table(con, files_per_partition=2)
    rows = con.execute(f"SELECT count(*) FROM {table}").fetchone()
    one_file = limits(delete_files=1)
    [line] = run_job(con, monkeypatch, table, one_file)
    assert line.startswith(f"{table}: data files 12 -> 6, delete files 6 -> 0, ")
    assert line.endswith("(6 partitions with at least 1 delete files)"), line
    assert con.execute(f"SELECT count(*) FROM {table}").fetchone() == rows
    snapshot = latest_snapshot_id(con, table)
    assert run_job(con, monkeypatch, table, one_file) == [f"{table}: no compaction needed"]
    assert latest_snapshot_id(con, table) == snapshot


def test_files_from_before_partitioning_are_rewritten_once_into_the_default_spec(lake, monkeypatch):
    # A dbt first build writes one unpartitioned file, then its post-hook partitions the table.
    # The rewrite only picks that file by size, so its merge deletes would stay for good.
    con = lake
    table = "lake.maint.repartitioned"
    con.execute("CREATE SCHEMA lake.maint")
    con.execute(f"CREATE TABLE {table} (d DATE, v INT)")
    con.execute(
        f"INSERT INTO {table} SELECT make_date(2000 + y::INT, 1, 1), i::INT "
        "FROM range(3) a(y), range(10) b(i)"
    )
    con.execute(f"ALTER TABLE {table} SET PARTITIONED BY (year(d))")
    con.execute(f"UPDATE {table} SET v = v + 100 WHERE v < 3")
    rows = con.execute(f"SELECT * FROM {table} ORDER BY ALL").fetchall()
    default_spec = con.execute(
        f"SELECT DISTINCT spec_id FROM iceberg_partition_specs({table}) WHERE is_default"
    ).fetchone()[0]

    [line] = run_job(con, monkeypatch, table)
    assert ", delete files 1 -> 0, " in line, line
    files = con.execute(
        f"SELECT content, spec_id, count(*) FROM iceberg_files({table}) GROUP BY ALL"
    ).fetchall()
    assert files == [(0, default_spec, 3)]  # one file per year, all in the default spec
    assert con.execute(f"SELECT * FROM {table} ORDER BY ALL").fetchall() == rows

    snapshot = latest_snapshot_id(con, table)
    assert run_job(con, monkeypatch, table) == [f"{table}: no compaction needed"]
    assert latest_snapshot_id(con, table) == snapshot


def two_year_table(con) -> str:
    """lake.maint.years: 2000 and 2001, each 1,000 rows in one file (v 0 to 999) and 10 in a
    second (v 0 to 9), so a rewrite will choose both partitions. A DELETE writes one delete file
    per data file it removes rows from, so the tests below delete only rows with v >= 10."""
    table = "lake.maint.years"
    con.execute("CREATE SCHEMA lake.maint")
    con.execute(f"CREATE TABLE {table} (d DATE, v INT)")
    con.execute(f"ALTER TABLE {table} SET PARTITIONED BY (year(d))")
    for rows in (1000, 10):
        con.execute(
            f"INSERT INTO {table} SELECT make_date(2000 + y::INT, 1, 1), i::INT "
            f"FROM range(2) a(y), range({rows}) b(i)"
        )
    return table


def test_a_few_delete_files_with_a_tiny_deleted_share_need_no_compaction(lake):
    # What a daily refresh leaves: a few rows changed per day, one delete file per day.
    con = lake
    table = two_year_table(con)
    for v in (11, 12, 13):
        con.execute(f"DELETE FROM {table} WHERE v = {v}")
    files = con.execute(
        f"SELECT content, count(*), sum(record_count) FROM iceberg_files({table}) "
        "WHERE content <> 0 GROUP BY content"
    ).fetchall()
    assert files == [(1, 6, 6)]  # position deletes: 3 files and 3 rows in each partition
    parts = partition_files(con, table)
    assert sorted((p.data_rows, p.delete_files, p.deleted_rows, p.reachable) for p in parts) == [
        (1010, 3, 3, True),
        (1010, 3, 3, True),
    ]
    snapshot = latest_snapshot_id(con, table)
    assert not needs_compaction(con, table, DEFAULTS)
    assert compact(con, table, DEFAULTS) is None
    assert latest_snapshot_id(con, table) == snapshot


def test_a_partition_past_the_deleted_share_is_compacted(lake):
    con = lake
    table = two_year_table(con)
    con.execute(f"DELETE FROM {table} WHERE year(d) = 2001 AND v BETWEEN 10 AND 109")  # 9.9%
    assert not needs_compaction(con, table, DEFAULTS)
    con.execute(f"DELETE FROM {table} WHERE year(d) = 2001 AND v = 110")  # 101 of 1,010: 10%
    result = compact(con, table, DEFAULTS)
    assert result.reasons == ("1 partition with at least 10% of its rows deleted",)
    assert (result.delete_files_before, result.delete_files_after) == (2, 0)
    assert con.execute(f"SELECT count(*) FROM {table}").fetchone() == (2020 - 101,)


def test_a_partition_past_the_delete_file_count_is_compacted(lake):
    con = lake
    table = two_year_table(con)
    for v in (11, 12, 13):
        con.execute(f"DELETE FROM {table} WHERE year(d) = 2000 AND v = {v}")
    assert not needs_compaction(con, table, limits(delete_files=4))
    result = compact(con, table, limits(delete_files=3))
    assert result.reasons == ("1 partition with at least 3 delete files",)
    assert (result.delete_files_before, result.delete_files_after) == (3, 0)
    assert con.execute(f"SELECT count(*) FROM {table}").fetchone() == (2020 - 3,)
