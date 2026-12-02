"""The change set of a sync (spec 8.2): validate a source slice, then compare it with the target."""

from collections.abc import Sequence
from dataclasses import dataclass

import duckdb


class SourceError(Exception):
    """The source slice cannot be synced; nothing has been written."""


@dataclass(frozen=True)
class Changes:
    inserted: int
    updated: int
    deleted: int
    source_rows: int
    live_rows: int  # target rows in the scope with _deleted_at IS NULL, before the change


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _cols(names: Sequence[str], prefix: str = "") -> str:
    return ", ".join(f"{prefix}{_q(n)}" for n in names)


def validate_source(
    con: duckdb.DuckDBPyConnection,
    *,
    source_sql: str,
    key: Sequence[str],
    scope: str | None,
    label: str,
) -> int:
    """Return the source row count, or raise SourceError (with `label`) if it cannot be synced."""
    try:
        columns = {row[0] for row in con.execute(f"DESCRIBE {source_sql}").fetchall()}
        missing = [k for k in key if k not in columns]
        if missing:
            raise SourceError(f"{label}: key column(s) missing from the source: {missing}")
        keys = _cols(key)
        rows = con.execute(f"SELECT count(*) FROM ({source_sql}) AS s").fetchone()[0]
        if rows == 0:
            raise SourceError(f"{label}: the source is empty")
        any_null = " OR ".join(f"{_q(k)} IS NULL" for k in key)
        nulls = con.execute(
            f"SELECT count(*) FROM ({source_sql}) AS s WHERE {any_null}"
        ).fetchone()[0]
        if nulls:
            raise SourceError(f"{label}: {nulls} source rows have a null key")
        distinct = con.execute(
            f"SELECT count(*) FROM (SELECT DISTINCT {keys} FROM ({source_sql}) AS s)"
        ).fetchone()[0]
        if distinct != rows:
            raise SourceError(
                f"{label}: duplicate keys in the source ({rows - distinct} extra rows)"
            )
        if scope is not None:
            outside = con.execute(
                f"SELECT count(*) FROM ({source_sql}) AS s WHERE NOT coalesce(({scope}), false)"
            ).fetchone()[0]
            if outside:
                raise SourceError(
                    f"{label}: {outside} source rows fall outside the scope ({scope})"
                )
    except duckdb.IOException as err:
        # Only missing files are the source's fault. An HTTP error (HTTPException, e.g. S3
        # throttling) or a failed connection is often temporary: it propagates for a retry.
        if isinstance(err, duckdb.HTTPException) or "No files found" not in str(err):
            raise
        raise SourceError(f"{label}: no source files: {err}") from err
    except duckdb.InvalidInputException as err:  # a corrupt file, or text that does not parse
        raise SourceError(f"{label}: cannot read the source: {err}") from err
    return rows


def compute_changes(
    con: duckdb.DuckDBPyConnection,
    *,
    source_sql: str,
    target: str,
    key: Sequence[str],
    compared: Sequence[str],
    scope: str | None,
) -> Changes:
    """Create TEMP table `_changes` (key, compared columns, `_action`) and return the counts.

    Compared columns hold the source values, so they are NULL on 'delete' rows.
    """
    where = f"WHERE ({scope})" if scope else ""
    scoped = f"SELECT {_cols([*key, *compared])}, _deleted_at FROM {target} {where}"
    on = " AND ".join(f"s.{_q(k)} = t.{_q(k)}" for k in key)
    differs = " OR ".join(f"s.{_q(c)} IS DISTINCT FROM t.{_q(c)}" for c in compared) or "false"
    key_out = ", ".join(f"coalesce(s.{_q(k)}, t.{_q(k)}) AS {_q(k)}" for k in key)
    # With no compared columns (every column is a key), rows can only come, go or come back.
    values_out = "".join(f"s.{_q(c)}, " for c in compared)
    first = _q(key[0])
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _changes AS
        SELECT {key_out}, {values_out}
            CASE
                WHEN t.{first} IS NULL THEN 'insert'
                WHEN s.{first} IS NULL THEN 'delete'
                ELSE 'update'
            END AS _action
        FROM ({source_sql}) AS s
        FULL OUTER JOIN ({scoped}) AS t ON {on}
        WHERE t.{first} IS NULL
           OR (s.{first} IS NULL AND t._deleted_at IS NULL)
           OR (s.{first} IS NOT NULL AND (t._deleted_at IS NOT NULL OR {differs}))
    """)
    counts = dict(con.execute("SELECT _action, count(*) FROM _changes GROUP BY _action").fetchall())
    source_rows = con.execute(f"SELECT count(*) FROM ({source_sql}) AS s").fetchone()[0]
    live_rows = con.execute(
        f"SELECT count(*) FROM {target} {where}{' AND' if where else 'WHERE'} _deleted_at IS NULL"
    ).fetchone()[0]
    return Changes(
        inserted=counts.get("insert", 0),
        updated=counts.get("update", 0),
        deleted=counts.get("delete", 0),
        source_rows=source_rows,
        live_rows=live_rows,
    )
