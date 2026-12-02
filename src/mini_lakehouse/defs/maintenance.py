"""Table maintenance: weekly compaction of the maintained tables (spec 10)."""

import dagster as dg

from mini_lakehouse.defs.resources import LakehouseResource
from mini_lakehouse.maintenance import Thresholds, compact_all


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
