"""The whole flow through Dagster: RAW syncs, dbt build, a changed source, and failures."""

from datetime import UTC, datetime

import dagster as dg
import pytest

from mini_lakehouse.dbt_project import dbt_resource
from mini_lakehouse.defs import ingestion
from mini_lakehouse.defs.dbt import lakehouse_dbt_assets
from mini_lakehouse.defs.ingestion import (
    raw_ghcn_countries,
    raw_ghcn_daily,
    raw_ghcn_elements,
    raw_ghcn_states,
    raw_ghcn_stations,
)
from mini_lakehouse.defs.resources import GhcnSourceResource, LakehouseResource
from mini_lakehouse.lakehouse import connect
from tests.support.ghcn_fixture import BASE, CHANGED_2025, make_source, write_year

pytestmark = pytest.mark.integration

REFERENCE = [raw_ghcn_stations, raw_ghcn_countries, raw_ghcn_states, raw_ghcn_elements]


def lakehouse_resources(settings, src) -> dict:
    """The three resources, pointed at the test warehouse and the fixture source."""
    return {
        "lakehouse": LakehouseResource(
            warehouse=settings.warehouse,
            lock_path=str(settings.lock_path),
            max_delete_share=settings.max_delete_share,
        ),
        "source": GhcnSourceResource(root=src.root),
        "dbt": dbt_resource(),
    }


def test_sync_then_dbt_then_a_changed_source(lake, test_settings, tmp_path):
    src = make_source(tmp_path)
    resources = lakehouse_resources(test_settings, src)

    assert dg.materialize(REFERENCE, resources=resources).success
    for year in ("2024", "2025"):
        assert dg.materialize([raw_ghcn_daily], resources=resources, partition_key=year).success
    built = dg.materialize([lakehouse_dbt_assets], resources=resources)
    assert built.success
    assert all(e.passed for e in built.get_asset_check_evaluations())
    c = connect(test_settings)
    assert c.execute("SELECT count(*) FROM lake.marts.fct_daily_weather").fetchone() == (5,)

    write_year(tmp_path, 2025, CHANGED_2025)
    again = dg.materialize([raw_ghcn_daily], resources=resources, partition_key="2025")
    meta = again.get_asset_materialization_events()[0].step_materialization_data.materialization
    meta = meta.metadata
    assert (meta["inserted"].value, meta["updated"].value, meta["deleted"].value) == (1, 1, 2)
    assert {e.check_name: e.passed for e in again.get_asset_check_evaluations()} == {
        "live_rows_match_source": True,
        "no_duplicate_live_keys": True,
    }
    assert dg.materialize([lakehouse_dbt_assets], resources=resources).success
    assert connect(test_settings).execute(
        "SELECT count(*) FROM lake.marts.fct_station_month WHERE month_start = DATE '2025-01-01'"
    ).fetchone() == (1,)


def materializations(result) -> list[dg.AssetMaterialization]:
    return [
        e.step_materialization_data.materialization
        for e in result.get_asset_materialization_events()
    ]


def by_partition(result, name) -> dict:
    """One metadata value per materialized partition."""
    return {m.partition: m.metadata[name].value for m in materializations(result)}


def test_a_range_of_years_in_one_run(lake, test_settings, tmp_path):
    resources = lakehouse_resources(test_settings, make_source(tmp_path))
    result = dg.materialize(
        [raw_ghcn_daily],
        resources=resources,
        tags={
            "dagster/asset_partition_range_start": "2024",
            "dagster/asset_partition_range_end": "2025",
        },
    )
    assert result.success
    assert connect(test_settings).execute(
        "SELECT count(*) FROM lake.raw.ghcn_daily"
    ).fetchone() == (10,)
    # Each year carries its own sync's numbers, not the run's totals.
    assert by_partition(result, "source_rows") == {"2024": 6, "2025": 4}
    assert by_partition(result, "inserted") == {"2024": 6, "2025": 4}
    files = {
        year: list((tmp_path / f"parquet/by_year/YEAR={year}").glob("*/*.parquet"))
        for year in ("2024", "2025")
    }
    assert by_partition(result, "source_files") == {"2024": 3, "2025": 4}
    assert by_partition(result, "source_bytes") == {
        year: sum(f.stat().st_size for f in paths) for year, paths in files.items()
    }


def test_the_current_year_without_files_is_skipped(lake, test_settings, tmp_path):
    # NOAA publishes a new year's folder only once it has data for it.
    year = str(datetime.now(UTC).year)
    resources = lakehouse_resources(test_settings, make_source(tmp_path))  # 2024 and 2025 only
    result = dg.materialize([raw_ghcn_daily], resources=resources, partition_key=year)
    assert result.success
    [skipped] = materializations(result)
    assert skipped.partition == year and "skipped" in skipped.metadata
    assert skipped.metadata["source_files"].value == 0
    assert connect(test_settings).execute(
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_catalog = 'lake' AND table_name = 'ghcn_daily'"
    ).fetchone() == (0,)


def test_a_bad_year_fails_without_retries(lake, test_settings, tmp_path):
    resources = lakehouse_resources(test_settings, make_source(tmp_path))
    result = dg.materialize(
        [raw_ghcn_daily], resources=resources, partition_key="1999", raise_on_error=False
    )
    assert not result.success
    events = {e.event_type for e in result.all_events}
    assert dg.DagsterEventType.STEP_UP_FOR_RETRY not in events
    [failure] = [e for e in result.all_events if e.event_type == dg.DagsterEventType.STEP_FAILURE]
    assert "year 1999" in failure.step_failure_data.error.message


def test_a_failed_raw_check_fails_the_run_without_retries(
    lake, test_settings, tmp_path, monkeypatch
):
    # The checks are blocking, so `dg launch` exits non-zero and `make load` stops before dbt.
    # The sync has committed by then: the rows stay, for someone to look at.
    real_count = ingestion.count_live_rows
    monkeypatch.setattr(
        ingestion,
        "count_live_rows",
        lambda con, spec, scope: (real_count(con, spec, scope)[0], 1),  # one duplicated key
    )
    resources = lakehouse_resources(test_settings, make_source(tmp_path))
    result = dg.materialize(
        [raw_ghcn_daily], resources=resources, partition_key="2025", raise_on_error=False
    )
    assert not result.success
    assert {e.check_name: e.passed for e in result.get_asset_check_evaluations()} == {
        "live_rows_match_source": True,
        "no_duplicate_live_keys": False,
    }
    events = {e.event_type for e in result.all_events}
    assert dg.DagsterEventType.STEP_UP_FOR_RETRY not in events
    [failure] = [e for e in result.all_events if e.event_type == dg.DagsterEventType.STEP_FAILURE]
    assert "blocking asset check failed" in failure.step_failure_data.error.message
    assert connect(test_settings).execute(
        "SELECT count(*) FROM lake.raw.ghcn_daily"
    ).fetchone() == (len(BASE[2025]),)
