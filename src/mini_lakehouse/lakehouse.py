import fcntl
import time
from collections.abc import Iterator
from contextlib import contextmanager

import duckdb

from mini_lakehouse.settings import REPO_ROOT, Settings

CATALOG = "lake"


class LakehouseUnavailable(RuntimeError):
    """The catalog could not be reached or attached."""


def connect(settings: Settings) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB with the lakehouse attached as `lake`.

    The catalog vends short-lived storage credentials, so no storage settings are needed.
    """
    con = duckdb.connect()
    con.execute(f"SET memory_limit = '{settings.memory_limit}'")
    con.execute(f"SET threads = {settings.threads}")
    con.execute(f"SET temp_directory = '{REPO_ROOT / '.tmp'}'")
    con.execute("INSTALL httpfs; LOAD httpfs; INSTALL iceberg; LOAD iceberg;")
    try:
        attach(con, settings.warehouse, CATALOG, settings)
    except duckdb.Error as exc:
        con.close()
        # Only "nothing is listening" means the services are down; other failures
        # (unknown warehouse, auth) propagate unchanged.
        if not (isinstance(exc, duckdb.IOException) and "Could not connect" in str(exc)):
            raise
        raise LakehouseUnavailable(
            f"Cannot attach warehouse '{settings.warehouse}' at {settings.catalog_uri}. "
            f"Are the services running? Try `make up`. ({exc})"
        ) from exc
    return con


def attach(con: duckdb.DuckDBPyConnection, warehouse: str, name: str, settings: Settings) -> None:
    """Attach `warehouse` as the catalog `name`, with no storage settings: the catalog vends
    short-lived credentials for each table."""
    con.execute(
        f"ATTACH '{warehouse}' AS {name} "
        f"(TYPE iceberg, URI '{settings.catalog_uri}', AUTHORIZATION_TYPE 'none')"
    )


@contextmanager
def writer_lock(settings: Settings, timeout_seconds: float = 600.0) -> Iterator[None]:
    """Hold an exclusive lock on `settings.lock_path`; raise TimeoutError if it stays taken.

    flock is per open file description, so this is not reentrant: never nest it.
    """
    settings.lock_path.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + timeout_seconds
    with open(settings.lock_path, "a") as lock_file:
        while True:
            try:
                fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"Another writer holds {settings.lock_path}; gave up after "
                        f"{timeout_seconds:g}s."
                    ) from None
                time.sleep(0.1)
        try:
            yield
        finally:
            fcntl.flock(lock_file, fcntl.LOCK_UN)


def latest_snapshot_id(con: duckdb.DuckDBPyConnection, table: str) -> int | None:
    """The newest snapshot id of an Iceberg table, or None if it has no snapshot."""
    row = con.execute(
        f"SELECT snapshot_id FROM iceberg_snapshots({table}) ORDER BY sequence_number DESC LIMIT 1"
    ).fetchone()
    return row[0] if row else None
