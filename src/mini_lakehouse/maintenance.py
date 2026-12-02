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


# The size band of DuckDB 2.0.1's rewrite for its default 512 MiB target file size: a data file
# below 75% of the target or above 180% of it is a candidate, and a partition is rewritten when
# it holds at least `min_input_files` candidates or one oversized file (duckdb-iceberg's
# rewrite_data_files_planner.cpp). Delete files play no part in that choice. `compact` passes
# these bounds, so `needs_compaction` judges by the same numbers what a rewrite would touch.
REWRITE_MIN_FILE_BYTES = 512 * 1024 * 1024 * 3 // 4
REWRITE_MAX_FILE_BYTES = 512 * 1024 * 1024 * 9 // 5
SMALL_FILE_BYTES = 16 * 1024 * 1024


@dataclass(frozen=True)
class CompactionResult:
    table: str
    data_files_before: int
    delete_files_before: int
    data_files_after: int
    delete_files_after: int
    bytes_rewritten: int
    every_file: bool  # the whole table was rewritten: forced, or out of an older spec


@dataclass(frozen=True)
class FileCounts:
    data_files: int
    delete_files: int
    # Delete files in groups a rewrite would rewrite, so the rewrite can apply them.
    actionable_delete_files: int
    # Small data files that share their group with another small data file.
    mergeable_small_files: int
    # Data files written under an older partition spec than the table's default.
    older_spec_data_files: int


def _default_spec_id(con: duckdb.DuckDBPyConnection, table: str) -> int:
    return con.execute(
        f"SELECT DISTINCT spec_id FROM iceberg_partition_specs({table}) WHERE is_default"
    ).fetchone()[0]


def _file_counts(
    con: duckdb.DuckDBPyConnection, table: str, small_file_bytes: int = SMALL_FILE_BYTES
) -> FileCounts:
    """Count a table's files by what compaction can do with them.

    The rewrite groups files as DuckDB 2.0.1's planner does: files of the default partition spec
    by partition value, and the files of every older spec together in one group. A lone small
    file can never be merged away, and a lone data file is never rewritten, so the delete files
    beside it stay: reads still apply them (merge-on-read), but no rewrite removes them. An
    unpartitioned table is one partition: iceberg_files then has no `partition` column at all.
    """
    columns = {
        row[0] for row in con.execute(f"DESCRIBE SELECT * FROM iceberg_files({table})").fetchall()
    }
    partition = "partition" if "partition" in columns else "NULL"
    row = con.execute(
        "WITH files AS (SELECT content, spec_id = $default AS current_spec, "
        f"CASE WHEN spec_id = $default THEN {partition} END AS part, file_size_in_bytes "
        f"FROM iceberg_files({table})), "
        "groups AS (SELECT "
        "count(*) FILTER (WHERE content = 0) AS data_files, "
        "count(*) FILTER (WHERE content <> 0) AS delete_files, "
        "count(*) FILTER (WHERE content = 0 AND file_size_in_bytes < $small) AS small, "
        "count(*) FILTER (WHERE content = 0 "
        "AND (file_size_in_bytes < $min OR file_size_in_bytes > $max)) AS candidates, "
        "count(*) FILTER (WHERE content = 0 AND file_size_in_bytes > $max) AS oversized, "
        "count(*) FILTER (WHERE content = 0 AND NOT current_spec) AS older_spec "
        "FROM files GROUP BY current_spec, part) "
        "SELECT coalesce(sum(data_files), 0), coalesce(sum(delete_files), 0), "
        "coalesce(sum(delete_files) FILTER (WHERE candidates >= 2 OR oversized >= 1), 0), "
        "coalesce(sum(small) FILTER (WHERE small >= 2), 0), "
        "coalesce(sum(older_spec), 0) FROM groups",
        {
            "default": _default_spec_id(con, table),
            "small": small_file_bytes,
            "min": REWRITE_MIN_FILE_BYTES,
            "max": REWRITE_MAX_FILE_BYTES,
        },
    ).fetchone()
    return FileCounts(*(int(value) for value in row))


def needs_compaction(
    con: duckdb.DuckDBPyConnection,
    table: str,
    *,
    max_delete_files: int = 5,
    max_small_files: int = 20,
    small_file_bytes: int = SMALL_FILE_BYTES,
) -> bool:
    """True when the table has data files of an older partition spec, or when a rewrite could
    apply more delete files, or merge more small data files, than allowed.

    Older-spec files come from a dbt first build, written before its post-hook partitions the
    table. The rewrite would pick such a file only by its size, so the merge deletes against it
    would pile up for good; `compact` rewrites the whole table into the default spec once
    instead. Delete files no rewrite can reach do not count: they would trigger a run that
    changes nothing, every time."""
    counts = _file_counts(con, table, small_file_bytes)
    return (
        counts.older_spec_data_files > 0
        or counts.actionable_delete_files > max_delete_files
        or counts.mergeable_small_files > max_small_files
    )


def compact(
    con: duckdb.DuckDBPyConnection, table: str, *, force: bool = False
) -> CompactionResult | None:
    """Rewrite the table's data files, applying its delete files. None if not needed.

    Every file is rewritten, into the default partition spec, when forced or when the table
    still holds files of an older spec. The caller holds the writer lock; this does not take it.
    """
    if not force and not needs_compaction(con, table):
        return None
    before = _file_counts(con, table)
    every_file = force or before.older_spec_data_files > 0
    options = (
        f"min_input_files => 2, min_file_size_bytes => {REWRITE_MIN_FILE_BYTES}, "
        f"max_file_size_bytes => {REWRITE_MAX_FILE_BYTES}"
    )
    if every_file:
        options += f", rewrite_all => true, output_spec_id => {_default_spec_id(con, table)}"
    cursor = con.execute(f"CALL iceberg_rewrite_data_files('{table}', {options})")
    columns = [column[0] for column in cursor.description]
    bytes_index = columns.index("rewritten_bytes_count")
    bytes_rewritten = sum(row[bytes_index] or 0 for row in cursor.fetchall())
    after = _file_counts(con, table)  # measured, not taken from the rewrite's own report
    return CompactionResult(
        table,
        before.data_files,
        before.delete_files,
        after.data_files,
        after.delete_files,
        bytes_rewritten,
        every_file,
    )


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
            f"delete files {result.delete_files_before} -> {result.delete_files_after}, "
            f"{result.bytes_rewritten} bytes rewritten"
            + (", every file into the default partition spec" if result.every_file else "")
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
