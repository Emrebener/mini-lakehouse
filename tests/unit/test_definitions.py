"""The Dagster code location: assets, lineage, checks, partitions, schedules and automation."""

import dataclasses
import os
import shutil
import sys
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg

from mini_lakehouse.dbt_project import dbt_environment
from mini_lakehouse.dbt_runtime import MANIFEST_DIR
from mini_lakehouse.definitions import defs as load_definitions
from mini_lakehouse.defs import automation
from mini_lakehouse.defs import maintenance as maintenance_defs
from mini_lakehouse.defs.automation import daily_reference_refresh, daily_refresh
from mini_lakehouse.defs.dbt import lakehouse_dbt_assets
from mini_lakehouse.defs.ingestion import YEARS
from mini_lakehouse.defs.resources import LakehouseResource
from mini_lakehouse.lakehouse import writer_lock
from mini_lakehouse.settings import REPO_ROOT, Settings

DAILY = dg.AssetKey(["raw", "ghcn_daily"])
REFERENCE = [
    dg.AssetKey(["raw", name])
    for name in ("ghcn_stations", "ghcn_countries", "ghcn_states", "ghcn_elements")
]


def test_assets_and_lineage():
    defs = load_definitions()
    keys = {k.to_user_string() for k in defs.resolve_asset_graph().get_all_asset_keys()}
    assert {
        "raw/ghcn_daily",
        "raw/ghcn_stations",
        "raw/ghcn_countries",
        "raw/ghcn_states",
        "raw/ghcn_elements",
        "staging/stg_ghcn__observations",
        "staging/stg_ghcn__stations",
        "staging/stg_ghcn__elements",
        "marts/dim_station",
        "marts/dim_element",
        "marts/fct_daily_weather",
        "marts/fct_station_month",
    } <= keys
    graph = defs.resolve_asset_graph()
    assert DAILY in graph.get(dg.AssetKey(["staging", "stg_ghcn__observations"])).parent_keys


def test_every_raw_asset_declares_both_checks():
    checks = load_definitions().resolve_asset_graph().asset_check_keys
    for key in (DAILY, *REFERENCE):
        assert {c.name for c in checks if c.asset_key == key} == {
            "live_rows_match_source",
            "no_duplicate_live_keys",
        }


def test_every_resource_is_provided():
    # Building the job of all assets fails if an asset needs a resource that is not defined.
    load_definitions().resolve_implicit_global_asset_job_def()


def test_year_partitions():
    keys = YEARS.get_partition_keys()
    assert keys[0] == "1750" and keys[-1] == str(datetime.now(UTC).year)


def test_daily_refresh_on_new_years_day_stops_at_the_last_known_year(monkeypatch):
    # dg dev started in 2026 and still running on 1 January 2027: YEARS ends at 2026.
    monkeypatch.setattr(
        automation, "YEARS", dg.StaticPartitionsDefinition([str(y) for y in range(1750, 2027)])
    )
    context = dg.build_schedule_context(
        scheduled_execution_time=datetime(2027, 1, 1, 12, tzinfo=UTC)
    )
    [request] = daily_refresh.evaluate_tick(context).run_requests
    assert request.tags["dagster/asset_partition_range_start"] == "2026"
    assert request.tags["dagster/asset_partition_range_end"] == "2026"


def test_daily_refresh_requests_two_years_and_the_reference_tables():
    # Two schedules on one cron: the scheduler launches a schedule's own job only, whatever
    # job_name a RunRequest names, so one schedule cannot start both jobs.
    context = dg.build_schedule_context(
        scheduled_execution_time=datetime(2026, 12, 1, 12, tzinfo=UTC)
    )
    by_job = {
        schedule.job_name: schedule.evaluate_tick(context).run_requests
        for schedule in (daily_refresh, daily_reference_refresh)
    }
    assert set(by_job) == {"raw_daily_job", "raw_reference_job"}
    [daily] = by_job["raw_daily_job"]
    assert daily.tags["dagster/asset_partition_range_start"] == "2025"
    assert daily.tags["dagster/asset_partition_range_end"] == "2026"
    assert len(by_job["raw_reference_job"]) == 1
    for schedule in (daily_refresh, daily_reference_refresh):
        assert (schedule.cron_schedule, schedule.execution_timezone) == ("0 12 * * *", "UTC")


def test_every_raw_check_is_blocking():
    # A failed RAW check fails the run, so `make load` stops before dbt (dg launch exits non-zero).
    graph = load_definitions().resolve_asset_graph()
    checks = [c for c in graph.asset_check_keys if c.asset_key in (DAILY, *REFERENCE)]
    assert len(checks) == 10
    assert all(graph.get_check_spec(c).blocking for c in checks)


def automation_after_a_refresh(raw_checks_pass: bool) -> set[dg.AssetKey]:
    """The automation sensor's view of the 12:00 refresh, with most years never loaded: the dbt
    assets it requests once both RAW runs have reported their checks."""
    defs = load_definitions()
    instance = dg.DagsterInstance.ephemeral()

    def materialized(key, partition=None, passed=True):
        instance.report_runless_asset_event(dg.AssetMaterialization(key, partition=partition))
        if key in (DAILY, *REFERENCE):
            for name in ("live_rows_match_source", "no_duplicate_live_keys"):
                instance.report_runless_asset_event(
                    dg.AssetCheckEvaluation(key, name, passed=passed, blocking=True)
                )

    def evaluate(minute, cursor=None):
        return dg.evaluate_automation_conditions(
            defs=defs,
            instance=instance,
            evaluation_time=datetime(2026, 12, 1, 12, minute, tzinfo=UTC),
            cursor=cursor,
        )

    for year in ("2024", "2025"):
        materialized(DAILY, year)
    for key in (*REFERENCE, *lakehouse_dbt_assets.keys):
        materialized(key)
    before = evaluate(0)
    assert before.total_requested == 0

    for year in ("2025", "2026"):
        materialized(DAILY, year, passed=raw_checks_pass)
    for key in REFERENCE:
        materialized(key)
    after = evaluate(5, before.cursor)
    return {k for k in lakehouse_dbt_assets.keys if after.get_num_requested(k)}


def test_a_raw_refresh_requests_every_dbt_asset():
    # Every dbt model reads RAW, directly or through another model.
    assert automation_after_a_refresh(raw_checks_pass=True) == set(lakehouse_dbt_assets.keys)


def test_a_failed_raw_check_holds_back_the_models_that_read_it():
    requested = automation_after_a_refresh(raw_checks_pass=False)
    # The station and element models read only the reference tables, whose checks passed.
    assert {k.to_user_string() for k in requested} == {
        "staging/stg_ghcn__stations",
        "staging/stg_ghcn__elements",
        "marts/dim_station",
        "marts/dim_element",
    }


def test_dbt_runs_the_venv_dbt_with_dbt_env():
    dbt = load_definitions().resources["dbt"]
    assert dbt.dbt_executable == str(Path(sys.executable).parent / "dbt")

    before = dict(os.environ)
    with dbt_environment(dataclasses.replace(Settings.from_env(), warehouse="test_x")):
        assert os.environ["ADBC_DRIVER_PATH"] == str(MANIFEST_DIR)
        assert os.environ["TZ"] == "UTC"
        assert os.environ["DBT_SEND_ANONYMOUS_USAGE_STATS"] == "false"
        assert os.environ["LAKEHOUSE_WAREHOUSE"] == "test_x"
    assert dict(os.environ) == before


def test_instance_allows_one_run_at_a_time(tmp_path, monkeypatch):
    shutil.copy(REPO_ROOT / ".dagster_home" / "dagster.yaml", tmp_path / "dagster.yaml")
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))
    with dg.DagsterInstance.get() as instance:
        assert instance.get_concurrency_config().run_queue_config.max_concurrent_runs == 1


def test_weekly_compaction_runs_the_compaction_job_on_sundays_at_3_utc():
    defs = load_definitions()
    assert defs.resolve_job_def("compaction_job")
    schedule = defs.resolve_schedule_def("weekly_compaction")
    assert schedule.job_name == "compaction_job"
    assert (schedule.cron_schedule, schedule.execution_timezone) == ("0 3 * * 0", "UTC")


def test_weekly_spark_maintenance_runs_an_hour_after_compaction():
    defs = load_definitions()
    assert defs.resolve_job_def("spark_maintenance_job")
    schedule = defs.resolve_schedule_def("weekly_spark_maintenance")
    assert schedule.job_name == "spark_maintenance_job"
    assert schedule.cron_schedule == "0 4 * * 0" and schedule.execution_timezone == "UTC"
    # Off until the owner switches it on in the UI: that is the owner's go for expiry on lakehouse.
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED


def test_the_op_applies_and_never_holds_the_lock_itself(monkeypatch, tmp_path):
    defs = load_definitions()
    seen = {}

    def fake_maintain(settings, **kw):
        with writer_lock(settings, timeout_seconds=0.2):  # free: the op did not take it
            seen.update(kw, warehouse=settings.warehouse)
        return {"tables": []}

    monkeypatch.setattr(maintenance_defs, "maintain", fake_maintain)
    resource = LakehouseResource(warehouse="w1", lock_path=str(tmp_path / "lock"))
    assert (
        defs.resolve_job_def("spark_maintenance_job")
        .execute_in_process(resources={"lakehouse": resource})
        .success
    )
    assert seen == {"apply": True, "warehouse": "w1"}
