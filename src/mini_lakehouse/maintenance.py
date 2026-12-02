"""Table maintenance: compaction of small data files and applied delete files (spec 10).

Every compaction leaves the replaced files behind and nothing frees them (spec 6.8), so
`compact` rewrites only when a table crosses a threshold, or when forced.
"""

import argparse
import sys
from collections.abc import Sequence
from dataclasses import dataclass

import duckdb

from mini_lakehouse.lakehouse import connect, writer_lock
from mini_lakehouse.settings import Settings

MAINTAINED = (
    "lake.raw.ghcn_daily",
    "lake.staging.stg_ghcn__observations",
    "lake.marts.fct_daily_weather",
    "lake.marts.fct_station_month",
)


@dataclass(frozen=True)
class CompactionResult:
    table: str
    data_files_before: int
    delete_files_before: int
    data_files_after: int
    bytes_rewritten: int


def _file_counts(
    con: duckdb.DuckDBPyConnection, table: str, small_file_bytes: int
) -> tuple[int, int, int]:
    """(data files, delete files, mergeable small data files).

    A small file is mergeable when another small data file shares its partition (same spec id
    and partition value): the rewrite merges files within a partition only, so a lone small
    file in its partition can never be compacted away. An unpartitioned table is one partition:
    iceberg_files then has no `partition` column at all.
    """
    columns = {
        row[0] for row in con.execute(f"DESCRIBE SELECT * FROM iceberg_files({table})").fetchall()
    }
    partition = "partition" if "partition" in columns else "NULL AS partition"
    return con.execute(
        f"WITH files AS (SELECT content, spec_id, {partition}, file_size_in_bytes "
        f"FROM iceberg_files({table})), "
        "small AS (SELECT count(*) AS n FROM files WHERE content = 0 AND file_size_in_bytes < ? "
        "GROUP BY spec_id, partition HAVING count(*) >= 2) "
        "SELECT (SELECT count(*) FROM files WHERE content = 0), "
        "(SELECT count(*) FROM files WHERE content <> 0), "
        "(SELECT coalesce(sum(n), 0) FROM small)",
        [small_file_bytes],
    ).fetchone()


def needs_compaction(
    con: duckdb.DuckDBPyConnection,
    table: str,
    *,
    max_delete_files: int = 5,
    max_small_files: int = 20,
    small_file_bytes: int = 16 * 1024 * 1024,
) -> bool:
    """True when the table has more delete files, or more small data files, than allowed."""
    _, delete_files, small_files = _file_counts(con, table, small_file_bytes)
    return delete_files > max_delete_files or small_files > max_small_files


def compact(
    con: duckdb.DuckDBPyConnection, table: str, *, force: bool = False
) -> CompactionResult | None:
    """Rewrite the table's data files, applying its delete files. None if not needed.

    The caller holds the writer lock; this does not take it.
    """
    if not force and not needs_compaction(con, table):
        return None
    data_before, delete_before, _ = _file_counts(con, table, 0)
    options = "min_input_files => 2" + (", rewrite_all => true" if force else "")
    cursor = con.execute(f"CALL iceberg_rewrite_data_files('{table}', {options})")
    columns = [column[0] for column in cursor.description]
    bytes_index = columns.index("rewritten_bytes_count")
    bytes_rewritten = sum(row[bytes_index] or 0 for row in cursor.fetchall())
    data_after, _, _ = _file_counts(con, table, 0)
    return CompactionResult(table, data_before, delete_before, data_after, bytes_rewritten)


def _exists(con: duckdb.DuckDBPyConnection, table: str) -> bool:
    catalog, schema, name = table.split(".")
    return (
        con.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?",
            [catalog, schema, name],
        ).fetchone()[0]
        > 0
    )


def compact_all(
    con: duckdb.DuckDBPyConnection, *, force: bool = False, log=print
) -> list[CompactionResult]:
    """Compact every maintained table that exists; skip a missing one with a note."""
    results = []
    for table in MAINTAINED:
        if not _exists(con, table):
            log(f"{table}: skipped, the table does not exist yet")
            continue
        result = compact(con, table, force=force)
        if result is None:
            log(f"{table}: no compaction needed")
            continue
        log(
            f"{table}: data files {result.data_files_before} -> {result.data_files_after}, "
            f"delete files removed {result.delete_files_before}, "
            f"{result.bytes_rewritten} bytes rewritten"
        )
        results.append(result)
    return results


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(prog="python -m mini_lakehouse.maintenance")
    parser.add_argument(
        "--all", action="store_true", help="compact every table, even below the threshold"
    )
    args = parser.parse_args(argv)
    settings = Settings.from_env()
    with writer_lock(settings):
        con = connect(settings)
        try:
            compact_all(con, force=args.all)
        finally:
            con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
