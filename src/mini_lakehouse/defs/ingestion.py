"""Extract + load: NOAA's GHCN-Daily files into RAW through the row-level sync (spec 8.2)."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import dagster as dg
import duckdb

from mini_lakehouse.changes import SourceError
from mini_lakehouse.defs.resources import GhcnSourceResource, LakehouseResource
from mini_lakehouse.settings import Settings
from mini_lakehouse.source import (
    COUNTRIES_FILE,
    FIRST_YEAR,
    STATES_FILE,
    STATIONS_FILE,
    GhcnSource,
    elements_files_sql,
    elements_sql,
)
from mini_lakehouse.sync import DeleteGuardError, sync_table
from mini_lakehouse.tables import (
    GHCN_COUNTRIES,
    GHCN_DAILY,
    GHCN_ELEMENTS,
    GHCN_STATES,
    GHCN_STATIONS,
    TableSpec,
)


def current_year() -> int:
    """The current year in UTC, the zone NOAA's yearly files and the schedules use."""
    return datetime.now(UTC).year


YEARS = dg.StaticPartitionsDefinition([str(year) for year in range(FIRST_YEAR, current_year() + 1)])

# Reading NOAA's bucket or talking to the catalog can fail for a moment: retry with growing pauses.
RETRY = dg.RetryPolicy(max_retries=3, delay=10, backoff=dg.Backoff.EXPONENTIAL)

# A retry cannot fix these: the source has no files, cannot be parsed or breaks the key and scope
# rules, or too many rows would be marked deleted. Both are raised before anything is written.
# HTTP and connection errors are not SourceErrors: they propagate, and RETRY retries them.
DO_NOT_RETRY = (SourceError, DeleteGuardError)

LIVE_ROWS_MATCH_SOURCE = "live_rows_match_source"
NO_DUPLICATE_LIVE_KEYS = "no_duplicate_live_keys"


@dataclass(frozen=True)
class SliceReport:
    """One synced slice (a year, or a whole reference table): its metadata and check counts."""

    metadata: dict[str, Any]
    source_rows: int
    live_rows: int  # counted by query after the sync
    duplicate_keys: int  # live keys held by more than one live row


def _asset_key(spec: TableSpec) -> list[str]:
    """lake.raw.ghcn_daily -> raw/ghcn_daily, the key the dbt source raw.ghcn_daily resolves to."""
    _, schema, table = spec.name.split(".")
    return [schema, table]


def _check_specs(spec: TableSpec) -> list[dg.AssetCheckSpec]:
    """Both checks are blocking: a failed one fails the run once the sync has committed, so
    `make load` stops before dbt, and the automation sensor holds back the models that read the
    table (DBT_AFTER_UPSTREAM). The rows stay written; the failure says to look at them."""
    key = _asset_key(spec)
    return [
        dg.AssetCheckSpec(
            LIVE_ROWS_MATCH_SOURCE,
            asset=key,
            description="After the sync, each synced scope has as many live rows as its source.",
            blocking=True,
        ),
        dg.AssetCheckSpec(
            NO_DUPLICATE_LIVE_KEYS,
            asset=key,
            description="No key appears on more than one live row in any synced scope.",
            blocking=True,
        ),
    ]


def count_live_rows(
    con: duckdb.DuckDBPyConnection, spec: TableSpec, scope: str | None
) -> tuple[int, int]:
    """Live rows in `scope` (the whole table if None), and the keys on more than one of them."""
    where = f"WHERE ({scope}) AND _deleted_at IS NULL" if scope else "WHERE _deleted_at IS NULL"
    keys = ", ".join(f'"{k}"' for k in spec.key)
    live = con.execute(f"SELECT count(*) FROM {spec.name} {where}").fetchone()[0]
    duplicates = con.execute(
        f"SELECT count(*) FROM (SELECT {keys} FROM {spec.name} {where} "
        f"GROUP BY {keys} HAVING count(*) > 1)"
    ).fetchone()[0]
    return live, duplicates


def check_results(reports: dict[str, SliceReport]) -> list[dg.AssetCheckResult]:
    """Both checks for a run: each passes only if it passes for every synced slice."""
    live = {
        label: {"live_rows": r.live_rows, "source_rows": r.source_rows}
        for label, r in reports.items()
    }
    duplicates = {label: r.duplicate_keys for label, r in reports.items()}
    return [
        dg.AssetCheckResult(
            check_name=LIVE_ROWS_MATCH_SOURCE,
            passed=all(r.live_rows == r.source_rows for r in reports.values()),
            metadata={"detail": dg.MetadataValue.json(live)},
        ),
        dg.AssetCheckResult(
            check_name=NO_DUPLICATE_LIVE_KEYS,
            passed=not any(duplicates.values()),
            metadata={"detail": dg.MetadataValue.json(duplicates)},
        ),
    ]


def _sync_slice(
    context: dg.AssetExecutionContext,
    con: duckdb.DuckDBPyConnection,
    spec: TableSpec,
    settings: Settings,
    *,
    source_sql: str,
    scope: str | None,
    label: str,
    files: tuple[int, int],
) -> SliceReport:
    """Sync one slice in its own commit, then count what the checks need."""
    try:
        result = sync_table(
            con,
            spec,
            source_sql=source_sql,
            scope=scope,
            label=label,
            max_delete_share=settings.max_delete_share,
        )
    except DO_NOT_RETRY as error:
        raise dg.Failure(description=str(error), allow_retries=False) from error
    live_rows, duplicate_keys = count_live_rows(con, spec, scope)
    context.log.info(
        f"{label}: {result.inserted} inserted, {result.updated} updated, {result.deleted} "
        f"deleted, {result.live_rows} live rows; snapshot {result.snapshot_id}"
    )
    return SliceReport(
        metadata={
            "inserted": result.inserted,
            "updated": result.updated,
            "deleted": result.deleted,
            "source_rows": result.source_rows,
            "live_rows": result.live_rows,
            "snapshot_id": result.snapshot_id,  # None: nothing was written
            "source_files": files[0],
            "source_bytes": files[1],
        },
        source_rows=result.source_rows,
        live_rows=live_rows,
        duplicate_keys=duplicate_keys,
    )


@dg.asset(
    key=_asset_key(GHCN_DAILY),
    group_name="ingestion",
    partitions_def=YEARS,
    # A range of years is one run that syncs them in order, so runs never queue on the lock.
    backfill_policy=dg.BackfillPolicy.single_run(),
    retry_policy=RETRY,
    check_specs=_check_specs(GHCN_DAILY),
)
def raw_ghcn_daily(
    context: dg.AssetExecutionContext, lakehouse: LakehouseResource, source: GhcnSourceResource
) -> dg.MaterializeResult:
    """NOAA's daily observations, one partition per year. Each year is synced in its own commit
    and has its own metadata. The current year is skipped while NOAA has no files for it yet."""
    src = source.get()
    settings = lakehouse.settings()
    reports: dict[str, SliceReport] = {}
    with lakehouse.writer() as con:
        for year in sorted(int(key) for key in context.partition_keys):
            label = f"year {year}"
            files = con.execute(src.year_files_sql(year)).fetchone()
            if files[0] == 0 and year == current_year():
                context.log.warning(f"{label}: NOAA has no files for it yet; skipped.")
                context.add_asset_metadata(
                    {"skipped": "no source files yet", "source_files": 0, "source_bytes": 0},
                    partition_key=str(year),
                )
                continue
            # Any other year without files fails here with a SourceError.
            reports[label] = _sync_slice(
                context,
                con,
                GHCN_DAILY,
                settings,
                source_sql=src.observations_sql(year),
                scope=src.year_scope(year),
                label=label,
                files=files,
            )
            context.add_asset_metadata(reports[label].metadata, partition_key=str(year))
    return dg.MaterializeResult(check_results=check_results(reports))


def _reference_asset(
    spec: TableSpec,
    source_sql: Callable[[GhcnSource], str],
    files_sql: Callable[[GhcnSource], str],
    description: str,
) -> dg.AssetsDefinition:
    """An unpartitioned RAW table that is synced whole on every run."""

    @dg.asset(
        key=_asset_key(spec),
        group_name="ingestion",
        retry_policy=RETRY,
        check_specs=_check_specs(spec),
        description=description,
    )
    def _asset(
        context: dg.AssetExecutionContext, lakehouse: LakehouseResource, source: GhcnSourceResource
    ) -> dg.MaterializeResult:
        src = source.get()
        settings = lakehouse.settings()
        with lakehouse.writer() as con:
            report = _sync_slice(
                context,
                con,
                spec,
                settings,
                source_sql=source_sql(src),
                scope=None,
                label=spec.name,
                files=con.execute(files_sql(src)).fetchone(),
            )
        return dg.MaterializeResult(
            metadata=report.metadata, check_results=check_results({spec.name: report})
        )

    return _asset


raw_ghcn_stations = _reference_asset(
    GHCN_STATIONS,
    GhcnSource.stations_sql,
    lambda src: src.reference_files_sql(STATIONS_FILE),
    "NOAA's station list (ghcnd-stations.txt).",
)
raw_ghcn_countries = _reference_asset(
    GHCN_COUNTRIES,
    GhcnSource.countries_sql,
    lambda src: src.reference_files_sql(COUNTRIES_FILE),
    "NOAA's country codes (ghcnd-countries.txt).",
)
raw_ghcn_states = _reference_asset(
    GHCN_STATES,
    GhcnSource.states_sql,
    lambda src: src.reference_files_sql(STATES_FILE),
    "NOAA's state and province codes (ghcnd-states.txt).",
)
raw_ghcn_elements = _reference_asset(
    GHCN_ELEMENTS,
    lambda _: elements_sql(),
    lambda _: elements_files_sql(),
    "Element codes, units and scales from NOAA's readme (reference/ghcn_elements.csv).",
)
