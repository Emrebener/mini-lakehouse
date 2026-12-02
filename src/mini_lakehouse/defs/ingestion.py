"""Extract + load: NOAA's GHCN-Daily files into RAW through the row-level sync (spec 8.2)."""

from collections.abc import Callable
from datetime import date

import dagster as dg
import duckdb

from mini_lakehouse.changes import SourceError
from mini_lakehouse.defs.resources import GhcnSourceResource, LakehouseResource
from mini_lakehouse.settings import Settings
from mini_lakehouse.source import GhcnSource, elements_sql
from mini_lakehouse.sync import DeleteGuardError, SyncResult, sync_table
from mini_lakehouse.tables import (
    GHCN_COUNTRIES,
    GHCN_DAILY,
    GHCN_ELEMENTS,
    GHCN_STATES,
    GHCN_STATIONS,
    TableSpec,
)

YEARS = dg.StaticPartitionsDefinition([str(year) for year in range(1750, date.today().year + 1)])

# Reading NOAA's bucket or talking to the catalog can fail for a moment: retry with growing pauses.
RETRY = dg.RetryPolicy(max_retries=3, delay=10, backoff=dg.Backoff.EXPONENTIAL)

# A retry cannot fix these: the source is invalid, or too many rows would be marked deleted.
# Both are raised before anything is written.
DO_NOT_RETRY = (SourceError, DeleteGuardError)

LIVE_ROWS_MATCH_SOURCE = "live_rows_match_source"
NO_DUPLICATE_LIVE_KEYS = "no_duplicate_live_keys"


def _asset_key(spec: TableSpec) -> list[str]:
    """lake.raw.ghcn_daily -> raw/ghcn_daily, the key the dbt source raw.ghcn_daily resolves to."""
    _, schema, table = spec.name.split(".")
    return [schema, table]


def _check_specs(spec: TableSpec) -> list[dg.AssetCheckSpec]:
    key = _asset_key(spec)
    return [
        dg.AssetCheckSpec(
            LIVE_ROWS_MATCH_SOURCE,
            asset=key,
            description="After the sync, the synced scope has as many live rows as the source.",
        ),
        dg.AssetCheckSpec(
            NO_DUPLICATE_LIVE_KEYS,
            asset=key,
            description="No key appears on more than one live row in the synced scope.",
        ),
    ]


def _sync(
    context: dg.AssetExecutionContext,
    con: duckdb.DuckDBPyConnection,
    spec: TableSpec,
    settings: Settings,
    *,
    source_sql: str,
    scope: str | None,
    label: str,
) -> SyncResult:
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
    context.log.info(
        f"{label}: {result.inserted} inserted, {result.updated} updated, {result.deleted} "
        f"deleted, {result.live_rows} live rows; snapshot {result.snapshot_id}"
    )
    return result


def _report(
    con: duckdb.DuckDBPyConnection,
    spec: TableSpec,
    results: dict[str, SyncResult],
    scope: str | None,
) -> dg.MaterializeResult:
    """The run's metadata and both checks. A run over several years reports their totals; Dagster
    attaches the same metadata to each year's materialization."""
    keys = ", ".join(f'"{k}"' for k in spec.key)
    where = f"WHERE ({scope}) AND" if scope else "WHERE"
    duplicates = con.execute(
        f"SELECT count(*) FROM (SELECT {keys} FROM {spec.name} {where} _deleted_at IS NULL "
        f"GROUP BY {keys} HAVING count(*) > 1)"
    ).fetchone()[0]
    mismatched = {
        label: f"{r.live_rows} live rows, {r.source_rows} source rows"
        for label, r in results.items()
        if r.live_rows != r.source_rows
    }
    snapshots = [r.snapshot_id for r in results.values() if r.snapshot_id is not None]

    def total(field: str) -> int:
        return sum(getattr(r, field) for r in results.values())

    return dg.MaterializeResult(
        metadata={
            "inserted": total("inserted"),
            "updated": total("updated"),
            "deleted": total("deleted"),
            "source_rows": total("source_rows"),
            "live_rows": total("live_rows"),
            "snapshot_id": snapshots[-1] if snapshots else None,  # None: nothing was written
        },
        check_results=[
            dg.AssetCheckResult(
                check_name=LIVE_ROWS_MATCH_SOURCE,
                passed=not mismatched,
                metadata={"mismatched": dg.MetadataValue.json(mismatched)},
            ),
            dg.AssetCheckResult(
                check_name=NO_DUPLICATE_LIVE_KEYS,
                passed=duplicates == 0,
                metadata={"duplicate_keys": duplicates},
            ),
        ],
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
    """NOAA's daily observations, one partition per year. Each year is synced in its own commit."""
    src = source.get()
    settings = lakehouse.settings()
    years = sorted(int(key) for key in context.partition_keys)
    with lakehouse.writer() as con:
        results = {
            f"year {year}": _sync(
                context,
                con,
                GHCN_DAILY,
                settings,
                source_sql=src.observations_sql(year),
                scope=src.year_scope(year),
                label=f"year {year}",
            )
            for year in years
        }
        scope = " OR ".join(f"({src.year_scope(year)})" for year in years)
        return _report(con, GHCN_DAILY, results, scope)


def _reference_asset(
    spec: TableSpec, source_sql: Callable[[GhcnSource], str], description: str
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
        settings = lakehouse.settings()
        with lakehouse.writer() as con:
            result = _sync(
                context,
                con,
                spec,
                settings,
                source_sql=source_sql(source.get()),
                scope=None,
                label=spec.name,
            )
            return _report(con, spec, {spec.name: result}, scope=None)

    return _asset


raw_ghcn_stations = _reference_asset(
    GHCN_STATIONS, GhcnSource.stations_sql, "NOAA's station list (ghcnd-stations.txt)."
)
raw_ghcn_countries = _reference_asset(
    GHCN_COUNTRIES, GhcnSource.countries_sql, "NOAA's country codes (ghcnd-countries.txt)."
)
raw_ghcn_states = _reference_asset(
    GHCN_STATES, GhcnSource.states_sql, "NOAA's state and province codes (ghcnd-states.txt)."
)
raw_ghcn_elements = _reference_asset(
    GHCN_ELEMENTS,
    lambda _: elements_sql(),
    "Element codes, units and scales from NOAA's readme (reference/ghcn_elements.csv).",
)
