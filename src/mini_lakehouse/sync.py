"""Apply a source slice to a RAW table in one commit (spec 8.2).

The caller holds `writer_lock`; `sync_table` does not take it.
"""

from dataclasses import dataclass
from datetime import UTC, datetime

import duckdb

from mini_lakehouse.changes import _cols, _q, compute_changes, validate_source
from mini_lakehouse.lakehouse import latest_snapshot_id
from mini_lakehouse.tables import TableSpec, ensure_table


class DeleteGuardError(Exception):
    """The change set would soft-delete more rows than the guard allows; nothing was written."""


@dataclass(frozen=True)
class SyncResult:
    inserted: int
    updated: int
    deleted: int
    source_rows: int
    live_rows: int  # rows in the scope with _deleted_at IS NULL, after the sync
    snapshot_id: int | None  # None when nothing was written


def _literal(moment: datetime) -> str:
    return f"TIMESTAMPTZ '{moment.astimezone(UTC).isoformat(sep=' ')}'"


def sync_table(
    con: duckdb.DuckDBPyConnection,
    spec: TableSpec,
    *,
    source_sql: str,
    scope: str | None,
    label: str,
    max_delete_share: float,
    allow_mass_delete: bool = False,
    now: datetime | None = None,
) -> SyncResult:
    """Make the scope of `spec` match `source_sql`, touching only the rows that differ."""
    # Validate first: a bad source must not even create the table.
    source_rows = validate_source(
        con, source_sql=source_sql, key=spec.key, scope=scope, label=label
    )
    ensure_table(con, spec)
    ts = _literal(now or datetime.now(UTC))
    columns = [name for name, _ in spec.columns]
    where = f"WHERE ({scope})" if scope else ""
    in_scope = con.execute(f"SELECT count(*) FROM {spec.name} {where}").fetchone()[0]

    if in_scope == 0:
        con.execute(
            f"INSERT INTO {spec.name} ({_cols(columns)}, _loaded_at, _updated_at, _deleted_at) "
            f"SELECT {_cols(columns)}, {ts}, {ts}, NULL FROM ({source_sql}) AS s"
        )
        return SyncResult(
            inserted=source_rows,
            updated=0,
            deleted=0,
            source_rows=source_rows,
            live_rows=source_rows,
            snapshot_id=latest_snapshot_id(con, spec.name),
        )

    changes = compute_changes(
        con,
        source_sql=source_sql,
        target=spec.name,
        key=spec.key,
        compared=spec.compared,
        scope=scope,
    )
    if changes.deleted > max_delete_share * changes.live_rows and not allow_mass_delete:
        raise DeleteGuardError(
            f"{label}: {changes.deleted} of {changes.live_rows} live rows would be deleted "
            f"(guard: {max_delete_share:.0%}). Nothing was written."
        )
    if changes.inserted + changes.updated + changes.deleted == 0:
        return SyncResult(0, 0, 0, source_rows, changes.live_rows, snapshot_id=None)

    on = " AND ".join(f"t.{_q(k)} = s.{_q(k)}" for k in spec.key)
    assign = ", ".join(f"{_q(c)} = s.{_q(c)}" for c in spec.compared)
    values = ", ".join(f"s.{_q(c)}" for c in columns)
    update = f"UPDATE SET {assign}, " if assign else "UPDATE SET "
    con.execute(f"""
        MERGE INTO {spec.name} AS t USING _changes AS s ON ({on})
        WHEN MATCHED AND s._action = 'delete'
            THEN UPDATE SET _deleted_at = {ts}, _updated_at = {ts}
        WHEN MATCHED THEN {update}_deleted_at = NULL, _updated_at = {ts}
        WHEN NOT MATCHED THEN
            INSERT ({_cols(columns)}, _loaded_at, _updated_at, _deleted_at)
            VALUES ({values}, {ts}, {ts}, NULL)
    """)
    live_rows = con.execute(
        f"SELECT count(*) FROM {spec.name} {where}{' AND' if where else 'WHERE'} "
        "_deleted_at IS NULL"
    ).fetchone()[0]
    return SyncResult(
        changes.inserted,
        changes.updated,
        changes.deleted,
        source_rows,
        live_rows,
        snapshot_id=latest_snapshot_id(con, spec.name),
    )
