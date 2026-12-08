"""Table maintenance: compaction of small data files and applied delete files (spec 10).

Every compaction leaves the replaced files behind until Spark's snapshot expiry frees them
(`make maintain ARGS=--apply`, or the weekly schedule), so `compact` rewrites only when a
partition crosses a threshold, or when forced.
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
    reasons: tuple[str, ...] = ()  # the rules a partition crossed; empty when none did (forced)


@dataclass(frozen=True)
class Thresholds:
    """When a partition needs compaction. Each is judged per partition (Settings has the
    defaults and their environment variables)."""

    delete_share: float  # position-delete rows, as a share of the partition's data rows
    delete_files: int  # delete files in the partition
    small_files: int  # more than this many small data files to merge in the partition

    @classmethod
    def from_settings(cls, settings: Settings) -> "Thresholds":
        return cls(
            delete_share=settings.compact_delete_share,
            delete_files=settings.compact_delete_files,
            small_files=settings.compact_small_files,
        )


@dataclass(frozen=True)
class PartitionFiles:
    """The files of one group that the rewrite plans together: a partition of the default spec,
    or every file of the older specs."""

    data_files: int
    data_rows: int
    delete_files: int
    deleted_rows: int  # rows that the position-delete files remove
    small_files: int  # data files below SMALL_FILE_BYTES
    reachable: bool  # the rewrite will choose this group: two candidates, or one oversized file
    older_spec: bool


def _default_spec_id(con: duckdb.DuckDBPyConnection, table: str) -> int:
    return con.execute(
        f"SELECT DISTINCT spec_id FROM iceberg_partition_specs({table}) WHERE is_default"
    ).fetchone()[0]


def partition_files(
    con: duckdb.DuckDBPyConnection, table: str, small_file_bytes: int = SMALL_FILE_BYTES
) -> list[PartitionFiles]:
    """A table's files, grouped as DuckDB 2.0.1's rewrite planner groups them.

    Files of the default partition spec are grouped by partition value, and the files of every
    older spec together. In `iceberg_files`, `content` is 0 for a data file and 1 for a
    position-delete file, and `record_count` of a position-delete file is the number of rows
    it removes. An unpartitioned table is one partition: iceberg_files then has no `partition`
    column at all.
    """
    columns = {
        row[0] for row in con.execute(f"DESCRIBE SELECT * FROM iceberg_files({table})").fetchall()
    }
    partition = "partition" if "partition" in columns else "NULL"
    rows = con.execute(
        "WITH files AS (SELECT content, record_count, file_size_in_bytes, "
        "spec_id <> $default AS older_spec, "
        f"CASE WHEN spec_id = $default THEN {partition} END AS part "
        f"FROM iceberg_files({table})) "
        "SELECT count(*) FILTER (WHERE content = 0), "
        "coalesce(sum(record_count) FILTER (WHERE content = 0), 0), "
        "count(*) FILTER (WHERE content <> 0), "
        "coalesce(sum(record_count) FILTER (WHERE content = 1), 0), "
        "count(*) FILTER (WHERE content = 0 AND file_size_in_bytes < $small), "
        "count(*) FILTER (WHERE content = 0 "
        "AND (file_size_in_bytes < $min OR file_size_in_bytes > $max)) >= 2 "
        "OR count(*) FILTER (WHERE content = 0 AND file_size_in_bytes > $max) >= 1, "
        "older_spec "
        "FROM files GROUP BY older_spec, part",
        {
            "default": _default_spec_id(con, table),
            "small": small_file_bytes,
            "min": REWRITE_MIN_FILE_BYTES,
            "max": REWRITE_MAX_FILE_BYTES,
        },
    ).fetchall()
    return [
        PartitionFiles(int(a), int(b), int(c), int(d), int(e), bool(f), bool(g))
        for a, b, c, d, e, f, g in rows
    ]


def _partitions(count: int) -> str:
    return f"{count} partition" + ("" if count == 1 else "s")


def compaction_reasons(partitions: Sequence[PartitionFiles], thresholds: Thresholds) -> list[str]:
    """Why a rewrite is worth its cost, one line per rule that a partition crosses; empty if
    none does.

    - Data files of an older partition spec (a dbt first build, written before its post-hook
      partitions the table): the rewrite would pick such a file only by its size, so the merge
      deletes against it would pile up for good. `compact` rewrites the whole table into the
      default spec once instead.
    - A partition whose deletes cost reads: its deleted rows reach `delete_share` of its data
      rows, or it holds `delete_files` delete files.
    - A partition with more than `small_files` small data files that a rewrite would merge.

    Only partitions the rewrite will choose count: a lone data file is never rewritten, so its
    delete files would trigger a run that changes nothing, every time.
    """
    reasons = []
    older = sum(p.data_files for p in partitions if p.older_spec)
    if older:
        reasons.append(f"{older} data file{'' if older == 1 else 's'} of an older partition spec")
    reachable = [p for p in partitions if p.reachable]
    share = sum(
        1
        for p in reachable
        if p.deleted_rows > 0 and p.deleted_rows >= thresholds.delete_share * p.data_rows
    )
    if share:
        reasons.append(
            f"{_partitions(share)} with at least {thresholds.delete_share * 100:g}% "
            f"of {'its' if share == 1 else 'their'} rows deleted"
        )
    files = sum(1 for p in reachable if p.delete_files >= thresholds.delete_files)
    if files:
        reasons.append(f"{_partitions(files)} with at least {thresholds.delete_files} delete files")
    # A small file is mergeable only beside another small file.
    small = sum(
        1 for p in reachable if p.small_files >= 2 and p.small_files > thresholds.small_files
    )
    if small:
        reasons.append(
            f"{_partitions(small)} with more than {thresholds.small_files} small files to merge"
        )
    return reasons


def needs_compaction(
    con: duckdb.DuckDBPyConnection,
    table: str,
    thresholds: Thresholds | None = None,
    *,
    small_file_bytes: int = SMALL_FILE_BYTES,
) -> bool:
    """True when a partition of the table crosses a threshold (see `compaction_reasons`).
    Without `thresholds`, they come from the environment (Settings)."""
    thresholds = thresholds or Thresholds.from_settings(Settings.from_env())
    return bool(compaction_reasons(partition_files(con, table, small_file_bytes), thresholds))


def compact(
    con: duckdb.DuckDBPyConnection,
    table: str,
    thresholds: Thresholds | None = None,
    *,
    force: bool = False,
) -> CompactionResult | None:
    """Rewrite the table's data files, applying its delete files. None if not needed.

    Without `thresholds`, they come from the environment (Settings). The rewrite cannot be
    limited to the partitions that crossed a threshold: it rewrites every partition it chooses
    by size. Every file is rewritten, into the default partition spec, when forced or when the
    table still holds files of an older spec. The caller holds the writer lock; this does not
    take it.
    """
    thresholds = thresholds or Thresholds.from_settings(Settings.from_env())
    before = partition_files(con, table)
    reasons = compaction_reasons(before, thresholds)
    if not force and not reasons:
        return None
    every_file = force or any(p.older_spec for p in before)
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
    after = partition_files(con, table)  # measured, not taken from the rewrite's own report
    return CompactionResult(
        table,
        sum(p.data_files for p in before),
        sum(p.delete_files for p in before),
        sum(p.data_files for p in after),
        sum(p.delete_files for p in after),
        bytes_rewritten,
        every_file,
        tuple(reasons),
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
    con: duckdb.DuckDBPyConnection,
    thresholds: Thresholds | None = None,
    *,
    force: bool = False,
    log=print,
) -> list[CompactionResult]:
    """Compact every maintained table that exists; skip a missing one with a note."""
    thresholds = thresholds or Thresholds.from_settings(Settings.from_env())
    results = []
    for table in MAINTAINED:
        if not _exists(con, table):
            log(f"{table}: skipped, the table does not exist yet")
            continue
        result = compact(con, table, thresholds, force=force)
        if result is None:
            log(f"{table}: no compaction needed")
            continue
        log(
            f"{table}: data files {result.data_files_before} -> {result.data_files_after}, "
            f"delete files {result.delete_files_before} -> {result.delete_files_after}, "
            f"{result.bytes_rewritten} bytes rewritten"
            + (", every file into the default partition spec" if result.every_file else "")
            + (f" ({'; '.join(result.reasons)})" if result.reasons else " (forced)")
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
            compact_all(con, Thresholds.from_settings(settings), force=args.all)
        finally:
            con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
