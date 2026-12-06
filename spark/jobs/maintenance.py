"""Snapshot expiry and orphan-file removal, with an audit first (Spark spec, section 8).

    maintenance.py --expire-days N --keep N --orphan-days N [--older-than ISO_TIME]
        [--orphans-older-than ISO_TIME] [--allow-recent-orphans] [--tables NS.T[,NS.T...]]
        [--apply]

For every table of the catalog `lake`, or those --tables names:

1. The audit: which snapshots expire (committed before the cutoff and not among the newest
   `keep`), and which data and delete files only they reference. Those are the files that expiry
   will delete.
2. With --apply, Iceberg's procedure `expire_snapshots` expires them.
3. The orphan files: files in the table's folder that no metadata references, written before
   the orphan cutoff. Iceberg's procedure `remove_orphan_files` lists them, and with --apply
   removes them.

Without --apply nothing is changed. With it, the job fails at the end if expiry deleted another
number of data and delete files than the audit predicted. The result:
{"job": "maintenance", "applied": ..., "cutoff": ..., "orphan_cutoff": ..., "tables": [...]}.
Each table's entry has `table`, `snapshots_before`, the audit's `predicted_files`,
`predicted_bytes` and `predicted_paths`, and `orphans`; with --apply also `snapshots_after` and
the procedure's `deleted_data_files`, `deleted_delete_files`, `deleted_manifests` and
`deleted_manifest_lists`.
"""

import argparse
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import reduce

from audit import files_only_expired, snapshots_to_expire
from pyspark.sql import DataFrame, Row, SparkSession
from session import build_session, emit_result

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
# Iceberg's orphan procedure refuses a cutoff newer than this.
ORPHAN_SAFETY = timedelta(hours=24)
# What an entry records when no snapshot expires and the procedure is not called.
NOTHING_DELETED = {
    "deleted_data_files": 0,
    "deleted_delete_files": 0,
    "deleted_manifests": 0,
    "deleted_manifest_lists": 0,
}


@dataclass(frozen=True)
class Plan:
    """What this run does, from its arguments. Both cutoffs are in UTC."""

    apply: bool
    cutoff: datetime
    keep: int
    orphan_cutoff: datetime
    recent_orphans: bool  # the orphan cutoff is less than 24 hours ago
    allow_recent_orphans: bool
    tables: list[str]  # `namespace.name`; empty means every table


def main(argv: list[str]) -> None:
    plan = read_plan(argv)
    refuse_recent_orphans(plan)
    spark = build_session("maintenance")
    tables = choose_tables(spark, plan.tables)
    entries = [maintain_table(spark, table, plan) for table in tables]
    report(plan, entries)
    spark.stop()


def read_plan(argv: list[str]) -> Plan:
    """The run's plan. The runner always passes the three settings; --older-than and
    --orphans-older-than override --expire-days and --orphan-days."""
    parser = argparse.ArgumentParser(prog="maintenance.py")
    parser.add_argument("--expire-days", type=int, required=True)
    parser.add_argument("--keep", type=int, required=True)
    parser.add_argument("--orphan-days", type=int, required=True)
    parser.add_argument("--older-than")
    parser.add_argument("--orphans-older-than")
    parser.add_argument("--allow-recent-orphans", action="store_true")
    parser.add_argument("--tables", default="")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    if args.keep < 1:
        parser.error("--keep must be at least 1: Iceberg always keeps a table's current snapshot.")
    now = datetime.now(timezone.utc)
    orphan_cutoff = utc_cutoff(args.orphans_older_than, now - timedelta(days=args.orphan_days))
    return Plan(
        apply=args.apply,
        cutoff=utc_cutoff(args.older_than, now - timedelta(days=args.expire_days)),
        keep=args.keep,
        orphan_cutoff=orphan_cutoff,
        recent_orphans=orphan_cutoff > now - ORPHAN_SAFETY,
        allow_recent_orphans=args.allow_recent_orphans,
        tables=[table for table in args.tables.split(",") if table],
    )


def utc_cutoff(iso_time: str | None, default: datetime) -> datetime:
    """`iso_time` if given, else `default`: an aware datetime in UTC, cut to the millisecond.

    A time without a zone is read as UTC. Aware, because PySpark turns an aware datetime into the
    same instant in any process time zone, and a naive one by the process's own zone. Whole
    milliseconds, because Iceberg drops the rest of a cutoff and compares commit times in
    milliseconds, and the audit must compare the same numbers.
    """
    moment = datetime.fromisoformat(iso_time) if iso_time else default
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    moment = moment.astimezone(timezone.utc)
    return moment.replace(microsecond=moment.microsecond // 1000 * 1000)


def refuse_recent_orphans(plan: Plan) -> None:
    """Stop before any table is touched if the orphan cutoff is less than 24 hours ago, unless
    --allow-recent-orphans is given, and then only with --apply.

    A file that a write still in progress has not committed yet looks like an orphan, so a
    recent cutoff could delete it. Iceberg's procedure refuses such a cutoff too, but only at the
    first table's orphan step, after that table's expiry.
    """
    if not plan.recent_orphans:
        return
    if not plan.allow_recent_orphans:
        raise SystemExit(
            f"Refused: the orphan cutoff {plan.orphan_cutoff.isoformat()} is less than 24 hours "
            "ago. A file that a write still in progress has not committed yet would look like an "
            "orphan and be deleted. Nothing was done."
        )
    if not plan.apply:
        raise SystemExit(
            "Refused: --allow-recent-orphans works only with --apply: Iceberg's action that "
            "removes recent orphans has no dry run. Nothing was done."
        )


def warehouse_tables(spark: SparkSession) -> list[str]:
    """Every table of the catalog `lake`, as `namespace.name`, sorted.

    Only top-level namespaces: this project creates no nested ones, and the reclaim refuses a
    warehouse that has them.
    """
    return sorted(
        f"{namespace.namespace}.{table.tableName}"
        for namespace in spark.sql("SHOW NAMESPACES IN lake").collect()
        for table in spark.sql(f"SHOW TABLES IN lake.{namespace.namespace}").collect()
    )


def choose_tables(spark: SparkSession, requested: list[str]) -> list[str]:
    """The tables requested, or every table. An unknown one stops the job before any table is
    touched, with the list of the tables there are."""
    tables = warehouse_tables(spark)
    unknown = [table for table in requested if table not in tables]
    if unknown:
        raise SystemExit(
            f"Refused: no table {', '.join(unknown)} in this warehouse. Its tables: "
            f"{', '.join(tables) or 'none'}. Nothing was done."
        )
    return requested or tables


def maintain_table(spark: SparkSession, table: str, plan: Plan) -> dict:
    """One table: the audit, then with --apply the expiry, then the orphan files."""
    snapshots = read_snapshots(spark, table)
    # The audit keeps the newest snapshots by commit time; Iceberg keeps the current snapshot's
    # newest ancestors. The two are the same while a table's history is a single line, as
    # everything this project writes is. If they ever differ, check_prediction fails the run.
    expiring = snapshots_to_expire(snapshots, plan.cutoff, plan.keep)
    nothing_expires = expiring.isEmpty()
    freed = [] if nothing_expires else freed_files(spark, table, snapshots, expiring)
    entry = {
        "table": table,
        "snapshots_before": snapshots.count(),
        "predicted_files": len(freed),
        "predicted_bytes": sum(file.file_size_in_bytes for file in freed),
        "predicted_paths": sorted(file.file_path for file in freed),
    }
    if plan.apply:
        if nothing_expires:
            # The procedure would change nothing, but still read every manifest of the table to
            # look for files to delete; so it is not called (Spark spec, section 19).
            entry |= NOTHING_DELETED
        else:
            entry |= expire_snapshots(spark, table, plan)
        entry["snapshots_after"] = read_snapshots(spark, table).count()
    entry["orphans"] = orphan_files(spark, table, plan)
    return entry


def read_snapshots(spark: SparkSession, table: str) -> DataFrame:
    """The table's snapshots, from its `snapshots` metadata table: each one's ID and commit time."""
    return spark.sql(f"SELECT snapshot_id, committed_at FROM lake.{table}.snapshots")


def freed_files(
    spark: SparkSession, table: str, snapshots: DataFrame, expiring: DataFrame
) -> list[Row]:
    """The data and delete files that only expiring snapshots reference.

    Each snapshot's files are the table's `files` metadata table read as of that snapshot
    (VERSION AS OF; Iceberg's Spark docs, "Time Travel with Metadata Tables"), with the
    snapshot's ID added.
    """
    per_snapshot = [
        spark.sql(
            f"SELECT CAST({row.snapshot_id} AS BIGINT) AS snapshot_id, file_path, content, "
            f"file_size_in_bytes FROM lake.{table}.files VERSION AS OF {row.snapshot_id}"
        )
        for row in snapshots.collect()
    ]
    files = reduce(DataFrame.unionByName, per_snapshot)
    return files_only_expired(files, expiring).collect()


def expire_snapshots(spark: SparkSession, table: str, plan: Plan) -> dict:
    """Iceberg's procedure, called as the spike ran it (spec 6.4); the files it deleted, by kind."""
    counts = spark.sql(
        f"CALL lake.system.expire_snapshots(table => 'lake.{table}', "
        f"older_than => TIMESTAMP '{sql_timestamp(plan.cutoff)}', retain_last => {plan.keep})"
    ).first()
    return {
        "deleted_data_files": counts.deleted_data_files_count,
        "deleted_delete_files": (
            counts.deleted_position_delete_files_count + counts.deleted_equality_delete_files_count
        ),
        "deleted_manifests": counts.deleted_manifest_files_count,
        "deleted_manifest_lists": counts.deleted_manifest_lists_count,
    }


def orphan_files(spark: SparkSession, table: str, plan: Plan) -> list[str]:
    """The table's orphan files written before the orphan cutoff: removed with --apply, else
    only listed.

    prefix_listing makes the procedure list the folder through the table's own file access; its
    default listing finds no file system for s3:// (spec 6.5).
    """
    if plan.recent_orphans:
        # main refused this before the first table; again here, so this is safe on its own.
        refuse_recent_orphans(plan)
        return remove_recent_orphans(spark, f"lake.{table}", to_millis(plan.orphan_cutoff))
    rows = spark.sql(
        f"CALL lake.system.remove_orphan_files(table => 'lake.{table}', "
        f"older_than => TIMESTAMP '{sql_timestamp(plan.orphan_cutoff)}', "
        f"prefix_listing => true, dry_run => {'false' if plan.apply else 'true'})"
    ).collect()
    return sorted(row.orphan_file_location for row in rows)


def remove_recent_orphans(spark: SparkSession, table: str, cutoff_ms: int) -> list[str]:
    """Remove the table's orphan files written before `cutoff_ms`, a cutoff less than 24 hours ago.

    Iceberg's procedure refuses such a cutoff, because a file that a write in progress has not
    committed yet looks like an orphan. Its error names the only other route, Iceberg's Action
    API, which this calls through PySpark's gateway to the JVM, with the same prefix listing.
    Only the tests and the practice measurement come here, with --allow-recent-orphans; no Make
    target and no schedule passes it.
    """
    jvm, session = spark._jvm, spark._jsparkSession
    iceberg_table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(session, table)
    result = (
        jvm.org.apache.iceberg.spark.actions.SparkActions.get(session)
        .deleteOrphanFiles(iceberg_table)
        .olderThan(cutoff_ms)
        .usePrefixListing(True)
        .execute()
    )
    return sorted(result.orphanFileLocations())


def report(plan: Plan, entries: list[dict]) -> None:
    """Print the result, then, with --apply, fail if expiry deleted another number of data and
    delete files than the audit predicted.

    The result comes first: when the check fails, the deletions are done and cannot be undone,
    and the result line is their record. The runner's SparkJobFailed then carries it in its
    output tail.
    """
    emit_result(
        {
            "job": "maintenance",
            "applied": plan.apply,
            "cutoff": plan.cutoff.isoformat(),
            "orphan_cutoff": plan.orphan_cutoff.isoformat(),
            "tables": entries,
        }
    )
    if plan.apply:
        check_prediction(entries)


def check_prediction(entries: list[dict]) -> None:
    """Fail if expiry deleted another number of data and delete files than the audit predicted.

    Nothing can be undone by then: the message, with both numbers, is the evidence.
    """
    wrong = [
        f"{entry['table']}: predicted {entry['predicted_files']}, deleted "
        f"{entry['deleted_data_files']} data and {entry['deleted_delete_files']} delete files"
        for entry in entries
        if entry["deleted_data_files"] + entry["deleted_delete_files"] != entry["predicted_files"]
    ]
    if wrong:
        raise SystemExit(
            "The audit's prediction differs from what expiry deleted: " + "; ".join(wrong)
        )


def sql_timestamp(moment: datetime) -> str:
    """A UTC time as the text of a Spark TIMESTAMP literal. Spark reads such a literal in the
    session's time zone, which the runner sets to UTC (spark.sql.session.timeZone)."""
    return moment.strftime("%Y-%m-%d %H:%M:%S.%f")


def to_millis(moment: datetime) -> int:
    """An aware datetime as milliseconds since 1970, the unit of Iceberg's Action API."""
    return (moment - EPOCH) // timedelta(milliseconds=1)


if __name__ == "__main__":
    main(sys.argv[1:])
