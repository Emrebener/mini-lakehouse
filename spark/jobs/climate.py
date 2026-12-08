"""The climate job: monthly figures per station, and their climate normals (Spark spec, section 9).

    climate.py --normal-first YEAR --normal-last YEAR --max-delete-share SHARE
        [--namespace NAME] [--months-only] [--explain] [--allow-mass-delete]

It reads RAW, `source.raw.ghcn_daily`, through the catalog `source`, and writes two tables
through the catalog `lake`:

- `lake.<namespace>.station_month`: one row per station and month, with dbt's fct_station_month
  columns except its surrogate key and `_is_deleted`; partitioned by the year of `month_start`.
- `lake.<namespace>.station_normal`: one row per station and calendar month, the means over the
  normal period of that month's figures. It is computed from station_month as just written, not
  from a second scan of RAW. --months-only leaves it out.

A table is written so that an unchanged rerun writes nothing: the first run creates it, and a
later run compares the result with the table and applies only the differences, in one MERGE.
That MERGE deletes a row that is gone, so these tables need no tombstone. The dbt marts do,
because dbt's incremental merge can only insert and update: a gone row is written as a tombstone
(`_is_deleted`), which a post-hook then deletes, in a second commit.

A MERGE that would delete more than --max-delete-share of a table's rows is refused, as the sync
refuses one in RAW: a wrong or truncated source must not empty a table. The job then stops
before it writes to that table or to a later one. --allow-mass-delete lets it through.

The result: {"job": "climate", "source_rows": ..., "tables": {"station_month": {...},
"station_normal": {...}}}. Each table's entry has `created`, `rows`, `inserted`, `updated`,
`deleted` and `snapshot_id`, which is null when nothing was written. With --explain it also has
`plan`: Spark's physical plan of station_month's query from RAW, as explain() prints it, before
the query runs.
"""

import argparse
import contextlib
import io
import sys
from dataclasses import dataclass

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.functions import partitioning
from session import build_session, emit_result
from weather import changes, station_days, station_months, station_normals, valid_observations

SOURCE_TABLE = "source.raw.ghcn_daily"
MONTH_KEYS = ["station_id", "month_start"]
NORMAL_KEYS = ["station_id", "month"]
# Set on the tables the job creates, so that a change of Iceberg's defaults cannot change what
# DuckDB 2.0.1 must read: format version 2, and a MERGE that rewrites data files rather than
# writing delete files, as the tests ran (Iceberg 1.12.0's defaults, configuration.md). The job
# runs no UPDATE or DELETE, so write.update.mode and write.delete.mode are not set.
TABLE_PROPERTIES = {"format-version": "2", "write.merge.mode": "copy-on-write"}

# Every change in one statement, so the table gets one snapshot. A gone row (`_gone`) carries
# only its key, which the table holds, so it always matches; `NOT s._gone` only makes sure that
# no gone row is ever inserted. For station_normal it reads:
#
#   MERGE INTO lake.climate.station_normal AS t
#   USING change_set AS s
#   ON t.station_id = s.station_id AND t.month = s.month
#   WHEN MATCHED AND s._gone THEN DELETE
#   WHEN MATCHED THEN UPDATE SET t.normal_tmax_c = s.normal_tmax_c, ...,
#       t.years_with_prcp = s.years_with_prcp
#   WHEN NOT MATCHED AND NOT s._gone THEN INSERT (station_id, month, normal_tmax_c, ...)
#       VALUES (s.station_id, s.month, s.normal_tmax_c, ...)
MERGE = """
MERGE INTO {table} AS t
USING change_set AS s
ON {keys_match}
WHEN MATCHED AND s._gone THEN DELETE
WHEN MATCHED THEN UPDATE SET {updates}
WHEN NOT MATCHED AND NOT s._gone THEN INSERT ({columns}) VALUES ({values})
"""


@dataclass(frozen=True)
class DeleteGuard:
    """How much of a table's rows one run may delete: more than `max_share` is refused, unless
    `allow` (--allow-mass-delete). The runner passes the share, LAKEHOUSE_MAX_DELETE_SHARE, the
    sync's own guard."""

    max_share: float
    allow: bool = False

    def check(self, table: str, deleted: int, rows: int) -> None:
        """Stop the job before `table` is written when the change set would delete more than
        `max_share` of the `rows` it holds."""
        if self.allow or deleted <= self.max_share * rows:
            return
        raise SystemExit(
            f"Refused: {table}: {deleted:,} of {rows:,} rows would be deleted (guard: "
            f"{self.max_share:.0%}). Nothing was written to it or to a later table. If the "
            "source is right, run again with --allow-mass-delete (allow_mass_delete=True in "
            "climate())."
        )


def main(argv: list[str]) -> None:
    args = read_args(argv)
    guard = DeleteGuard(args.max_delete_share, args.allow_mass_delete)
    spark = build_session("climate")
    refuse_missing_source(spark)
    result = {"job": "climate", "source_rows": source_rows(spark)}
    if args.explain:
        result["plan"] = explained(monthly(spark))
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{args.namespace}")
    tables = {"station_month": write_months(spark, args.namespace, guard)}
    if not args.months_only:
        tables["station_normal"] = write_normals(
            spark, args.namespace, args.normal_first, args.normal_last, guard
        )
    emit_result(result | {"tables": tables})
    spark.stop()


def read_args(argv: list[str]) -> argparse.Namespace:
    """The run's arguments. The runner always passes the normal period and the share."""
    parser = argparse.ArgumentParser(prog="climate.py")
    parser.add_argument("--namespace", default="climate")
    parser.add_argument("--normal-first", type=int, required=True)
    parser.add_argument("--normal-last", type=int, required=True)
    parser.add_argument("--months-only", action="store_true")
    parser.add_argument("--explain", action="store_true")
    parser.add_argument("--max-delete-share", type=float, required=True)
    parser.add_argument("--allow-mass-delete", action="store_true")
    return parser.parse_args(argv)


def refuse_missing_source(spark: SparkSession) -> None:
    """Stop before anything is written if the source warehouse has no RAW."""
    if not spark.catalog.tableExists(SOURCE_TABLE):
        raise SystemExit(
            f"Refused: there is no table {SOURCE_TABLE} to read. Is the source warehouse the "
            "right one, and loaded? Nothing was written."
        )


def source_rows(spark: SparkSession) -> int:
    """How many rows RAW holds, from its current snapshot's summary (`total-records`), not from a
    scan. The summary counts every row in the table's data files, also one that a delete file
    removes: after the sync has corrected rows, the job reads fewer rows than this."""
    snapshot_id = current_snapshot_id(spark, SOURCE_TABLE)
    if snapshot_id is None:
        return 0
    snapshot = spark.sql(
        f"SELECT summary FROM {SOURCE_TABLE}.snapshots WHERE snapshot_id = {snapshot_id}"
    ).first()
    return int(snapshot.summary["total-records"])


def monthly(spark: SparkSession) -> DataFrame:
    """station_month's rows from RAW, as a query not yet run."""
    return station_months(station_days(valid_observations(spark.table(SOURCE_TABLE))))


def explained(df: DataFrame) -> str:
    """Spark's physical plan of `df`, the text explain() prints, without running the query.

    explain() only prints, so its output is captured here, for the result line.
    """
    with contextlib.redirect_stdout(io.StringIO()) as text:
        df.explain()
    return text.getvalue().strip()


def write_months(spark: SparkSession, namespace: str, guard: DeleteGuard) -> dict:
    """station_month from RAW: the job's one scan of RAW."""
    months = stored(monthly(spark))
    return write_changes(
        spark,
        months,
        f"lake.{namespace}.station_month",
        MONTH_KEYS,
        guard,
        partition_by=partitioning.years("month_start"),
    )


def write_normals(
    spark: SparkSession, namespace: str, first_year: int, last_year: int, guard: DeleteGuard
) -> dict:
    """station_normal from station_month as just written, which is far smaller than RAW."""
    months = spark.table(f"lake.{namespace}.station_month")
    normals = station_normals(months, first_year, last_year)
    return write_changes(spark, normals, f"lake.{namespace}.station_normal", NORMAL_KEYS, guard)


def stored(df: DataFrame) -> DataFrame:
    """`df` computed once, now, and kept on the container's disk; what is built on it reads the
    stored rows, not its inputs.

    It is a local checkpoint, whose plan is the stored rows alone. The job stores two things:

    - The months. Comparing them with the table reads them twice (the new and changed rows, then
      the gone keys), and without this Spark would scan RAW for each: the two reads are pruned to
      different columns, so it cannot reuse one.
    - The change set. It is counted, then merged: stored, it is computed once for both. And a
      MERGE whose source view still reads an Iceberg table fails to plan on Spark 4.1.4 ("No plan
      for TableReference"; Spark spec, section 19).

    On disk rather than in memory: the heap is 1 GiB, and the job must not depend on what fits.
    """
    return df.localCheckpoint(eager=True, storageLevel=StorageLevel.DISK_ONLY)


def write_changes(
    spark: SparkSession,
    new: DataFrame,
    table: str,
    keys: list[str],
    guard: DeleteGuard,
    partition_by: Column | None = None,
) -> dict:
    """Make `table` hold the rows of `new`, writing only what differs, and say what was written.

    A new table is created from `new`. An existing one gets one MERGE of the change set: the new
    rows, the changed ones and the gone ones. With no change there is no MERGE, because an empty
    MERGE still commits a snapshot (Spark spec, section 19). Before the MERGE, `guard` stops the
    job if the change set deletes too much of the table.
    """
    if not spark.catalog.tableExists(table):
        return create_table(spark, new, table, partition_by)
    change_set = stored(changes(new, spark.table(table), keys))
    counts = count_changes(change_set, spark.table(table), keys)
    rows = spark.table(table).count()
    if not any(counts.values()):
        return {"created": False, "rows": rows, **counts, "snapshot_id": None}
    guard.check(table, counts["deleted"], rows)
    merge(spark, change_set, table, keys)
    return {
        "created": False,
        "rows": spark.table(table).count(),
        **counts,
        "snapshot_id": current_snapshot_id(spark, table),
    }


def create_table(
    spark: SparkSession, new: DataFrame, table: str, partition_by: Column | None
) -> dict:
    """Create `table` from `new` with the DataFrame writer, in one snapshot, with
    TABLE_PROPERTIES: every row is inserted."""
    writer = new.writeTo(table)
    for name, value in TABLE_PROPERTIES.items():
        writer = writer.tableProperty(name, value)
    if partition_by is not None:
        writer = writer.partitionedBy(partition_by)
    writer.create()
    rows = spark.table(table).count()
    return {
        "created": True,
        "rows": rows,
        "inserted": rows,
        "updated": 0,
        "deleted": 0,
        "snapshot_id": current_snapshot_id(spark, table),
    }


def count_changes(change_set: DataFrame, current: DataFrame, keys: list[str]) -> dict:
    """How many rows the change set inserts, updates and deletes in a table holding `current`.

    A gone row deletes one. Any other row updates one when the table holds its key, and is
    inserted when it does not.
    """
    deleted = change_set.where("_gone").count()
    kept = change_set.where("NOT _gone")
    updated = kept.join(current.select(*keys), keys, "left_semi").count()
    return {"inserted": kept.count() - updated, "updated": updated, "deleted": deleted}


def merge(spark: SparkSession, change_set: DataFrame, table: str, keys: list[str]) -> None:
    """Apply the change set to `table` in one MERGE, every column named (MERGE above)."""
    columns = [column for column in change_set.columns if column != "_gone"]
    change_set.createOrReplaceTempView("change_set")
    spark.sql(
        MERGE.format(
            table=table,
            keys_match=" AND ".join(f"t.{key} = s.{key}" for key in keys),
            updates=", ".join(f"t.{c} = s.{c}" for c in columns if c not in keys),
            columns=", ".join(columns),
            values=", ".join(f"s.{c}" for c in columns),
        )
    )


def current_snapshot_id(spark: SparkSession, table: str) -> int | None:
    """The table's current snapshot, the one its main branch points to (the `refs` metadata
    table); None if it has none."""
    ref = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()
    return ref.snapshot_id if ref else None


if __name__ == "__main__":
    main(sys.argv[1:])
