"""Freeing storage through the catalog, which deletes a table's folder when it is dropped with
purge (section 6.6 of docs/superpowers/specs/2026-12-05-spark-second-engine-design.md). DuckDB's
DROP TABLE asks for no purge, so its folders stay.

No storage key is used: the catalog deletes, and the filer is only read (`store`).
"""

import time
from collections.abc import Iterable

from mini_lakehouse import catalog, store
from mini_lakehouse.settings import Settings
from mini_lakehouse.spark_runtime import ReadOnlyWarehouse

POLL_SECONDS = 1.0


def warehouse_folder(settings: Settings) -> str:
    """The filer path of `settings.warehouse`'s folder: the bucket root and its key prefix."""
    prefixes = catalog.warehouse_prefixes()
    if settings.warehouse not in prefixes:
        raise LookupError(f"no warehouse named {settings.warehouse}")
    return f"{store.BUCKET_ROOT}/{prefixes[settings.warehouse]}"


def wait_until_empty(folders: Iterable[str], timeout: float) -> None:
    """Poll until every folder holds 0 bytes; TimeoutError naming those that still hold some."""
    deadline = time.monotonic() + timeout
    pending = list(folders)
    while True:
        pending = [folder for folder in pending if store.folder_bytes(folder) > 0]
        if not pending:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"The catalog's purge had not emptied {', '.join(pending)} after {timeout:g} s."
            )
        time.sleep(POLL_SECONDS)


def purge_tables(settings: Settings, *, wait: bool = True, timeout: float = 120.0) -> int:
    """Drop every view, every table with purge, then every namespace of `settings.warehouse`.

    Returns the number of tables dropped. With `wait`, polls until the folders of those tables
    hold 0 bytes (their locations are read before the drop). It does not wait for the folders of
    tables dropped earlier: with purge, the catalog may still be deleting them; without, they
    stay. Refuses a warehouse on the read-only list. Takes no lock: the caller makes sure that
    nothing else writes to the warehouse.
    """
    if settings.warehouse in settings.read_only_warehouses:
        raise ReadOnlyWarehouse(
            f"Refused: the read-only list (LAKEHOUSE_READ_ONLY_WAREHOUSES) holds "
            f"{settings.warehouse}. Nothing was dropped."
        )
    for namespace, view in catalog.views(settings):
        catalog.drop_view(settings, namespace, view)
    dropped, folders = 0, []
    for namespace, table in catalog.tables(settings):
        if wait:
            location = catalog.table_location(settings, namespace, table)
            folders.append(store.to_filer_path(location))
        catalog.drop_table(settings, namespace, table, purge=True)
        dropped += 1
    for namespace in catalog.namespaces(settings):
        catalog.drop_namespace(settings, namespace)
    if wait:
        wait_until_empty(folders, timeout)
    return dropped
