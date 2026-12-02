"""When things run: the daily RAW refresh, and dbt after it.

Nothing runs on its own until the two schedules and the automation sensor
(`default_automation_condition_sensor`) are switched on in the UI while `dg dev` runs.
"""

from datetime import UTC

import dagster as dg

from mini_lakehouse.defs.ingestion import (
    YEARS,
    raw_ghcn_countries,
    raw_ghcn_daily,
    raw_ghcn_elements,
    raw_ghcn_states,
    raw_ghcn_stations,
)

DAILY_CRON = "0 12 * * *"  # UTC

# Rebuild a dbt asset once something upstream of it has been updated. `eager()` normally also
# waits until no upstream partition is missing; most years of raw/ghcn_daily are never loaded,
# so that guard is removed. Each dbt asset still waits while a run for one of its own parents is
# queued or running. A sensor tick that falls between the two RAW runs therefore splits the
# build in two: the observation models first, the station and element models after.
# `eager()` ignores blocking checks, so the last term holds back a model whose RAW parent failed
# a check in its latest run. It looks at RAW parents only: dagster-dbt makes every error-severity
# dbt test a blocking check too, and `dbt build` already skips what follows a failed test.
DBT_AFTER_UPSTREAM = dg.AutomationCondition.eager().without(
    ~dg.AutomationCondition.any_deps_missing()
) & dg.AutomationCondition.all_deps_blocking_checks_passed().allow(
    dg.AssetSelection.groups("ingestion")
)

raw_daily_job = dg.define_asset_job("raw_daily_job", selection=[raw_ghcn_daily])
raw_reference_job = dg.define_asset_job(
    "raw_reference_job",
    selection=[raw_ghcn_stations, raw_ghcn_countries, raw_ghcn_states, raw_ghcn_elements],
)

# Two schedules on one cron, because the scheduler launches a schedule's own job only: a
# RunRequest's job_name is honoured for sensors, not schedules. Both runs are created on the
# same tick and the run queue (.dagster_home/dagster.yaml) runs them one after the other.


@dg.schedule(job=raw_daily_job, cron_schedule=DAILY_CRON, execution_timezone="UTC")
def daily_refresh(context: dg.ScheduleEvaluationContext) -> list[dg.RunRequest]:
    """The previous and the current year in one run. Older years change only by backfill.

    YEARS is fixed when the code location loads, so on 1 January a `dg dev` started the year
    before has no key for the new year yet: the range then stops at the last year it knows.
    """
    year = context.scheduled_execution_time.astimezone(UTC).year
    last = int(YEARS.get_partition_keys()[-1])
    return [
        dg.RunRequest(
            tags={
                "dagster/asset_partition_range_start": str(min(year - 1, last)),
                "dagster/asset_partition_range_end": str(min(year, last)),
            }
        )
    ]


daily_reference_refresh = dg.ScheduleDefinition(
    name="daily_reference_refresh",
    job=raw_reference_job,
    cron_schedule=DAILY_CRON,
    execution_timezone="UTC",
)
