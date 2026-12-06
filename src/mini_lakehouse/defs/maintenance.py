"""Table maintenance: weekly compaction of the maintained tables (spec 10), then Spark's snapshot
expiry and orphan-file removal in every table (Spark spec 8 and 11)."""

import dagster as dg

from mini_lakehouse.defs.resources import LakehouseResource
from mini_lakehouse.maintenance import Thresholds, compact_all
from mini_lakehouse.spark_runtime import maintain, maintenance_line


@dg.op
def compact_tables(context: dg.OpExecutionContext, lakehouse: LakehouseResource) -> None:
    """Compact every maintained table that needs it, holding the writer lock once for all."""
    thresholds = Thresholds.from_settings(lakehouse.settings())
    with lakehouse.writer() as con:
        compact_all(con, thresholds, log=context.log.info)


@dg.job
def compaction_job():
    compact_tables()


weekly_compaction = dg.ScheduleDefinition(
    name="weekly_compaction",
    job=compaction_job,
    cron_schedule="0 3 * * 0",
    execution_timezone="UTC",
)


@dg.op
def spark_maintenance(context: dg.OpExecutionContext, lakehouse: LakehouseResource) -> None:
    """Expire old snapshots and remove orphan files in every table, under the retention settings,
    and log one line per table.

    The runner takes the writer lock itself when it applies, so this op must not take it: the lock
    is not reentrant, and the runner would wait for the lock its own process holds (rule 4).
    """
    result = maintain(lakehouse.settings(), apply=True)
    for table in result["tables"]:
        context.log.info(maintenance_line(table, applied=True))


@dg.job
def spark_maintenance_job():
    spark_maintenance()


weekly_spark_maintenance = dg.ScheduleDefinition(
    name="weekly_spark_maintenance",
    job=spark_maintenance_job,
    cron_schedule="0 4 * * 0",
    execution_timezone="UTC",
)
