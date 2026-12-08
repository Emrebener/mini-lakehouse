"""Freeing storage through the catalog, which deletes a table's folder when it is dropped with
purge (sections 6.6 and 10 of docs/superpowers/specs/2026-12-05-spark-second-engine-design.md).
DuckDB's DROP TABLE asks for no purge, so its folders stay.

A folder under a warehouse's prefix is dead when no table or view of the warehouse is there. One
that holds a metadata file is reclaimed: its newest metadata file is registered as a table in
the namespace `reclaim`, and that table is dropped with purge. A top-level folder of the bucket is a
deleted warehouse's when no warehouse has it as its prefix; it is reclaimed in a warehouse of its
name, created for the purpose and deleted afterwards.

No storage key is used: the catalog deletes, and the filer is only read (`store`).

    python -m mini_lakehouse.reclaim [--apply] [--deleted-warehouse NAME ...] [--list-deleted]
"""

import argparse
import contextlib
import re
import subprocess
import sys
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace

from mini_lakehouse import catalog, store
from mini_lakehouse.lakehouse import writer_lock
from mini_lakehouse.settings import MAIN_WAREHOUSE, REPO_ROOT, ReadOnlyWarehouse, Settings

POLL_SECONDS = 1.0
# The namespace that dead folders are registered in, as r0, r1, ...; removed at the end.
NAMESPACE = "reclaim"
# Creates a warehouse as `make warehouse NAME=...` does; the name goes last.
CREATE_WAREHOUSE = ["docker", "compose", "run", "--rm", "-T", "lakekeeper-setup"]
# The names scripts/lakekeeper_setup.sh accepts.
WAREHOUSE_NAME = re.compile(r"[A-Za-z0-9_-]+")


@dataclass(frozen=True)
class Folder:
    """A dead folder: its filer path, the bytes under it, and its newest metadata file, if any."""

    path: str
    bytes: int
    metadata_file: str | None


def _refuse_read_only(name: str, settings: Settings) -> None:
    if name in settings.read_only_warehouses:
        raise ReadOnlyWarehouse(
            f"Refused: the read-only list (LAKEHOUSE_READ_ONLY_WAREHOUSES) holds {name}. "
            "Nothing was changed."
        )


def _overlaps(a: str, b: str) -> bool:
    """Whether one path is the other or lies inside it. Slashes at either end do not count, and
    an empty path is the root, which holds everything."""
    a, b = a.strip("/"), b.strip("/")
    return not a or not b or a == b or a.startswith(f"{b}/") or b.startswith(f"{a}/")


def dead_folders(live_locations: Iterable[str], folders: Iterable[str]) -> list[str]:
    """The folders that no live location is, lies in or holds, in the order given."""
    live = list(live_locations)
    return [folder for folder in folders if not any(_overlaps(folder, loc) for loc in live)]


def dead_prefixes(warehouse_prefixes: Iterable[str], top_level: Iterable[str]) -> list[str]:
    """The top-level folders of the bucket that no warehouse's key prefix is, lies in or holds."""
    return dead_folders(warehouse_prefixes, top_level)


def _folder_of(warehouse: str, prefixes: Mapping[str, str]) -> str:
    if warehouse not in prefixes:
        raise LookupError(f"no warehouse named {warehouse}")
    return f"{store.BUCKET_ROOT}/{prefixes[warehouse].strip('/')}"


def warehouse_folder(settings: Settings) -> str:
    """The filer path of `settings.warehouse`'s folder: the bucket root and its key prefix."""
    return _folder_of(settings.warehouse, catalog.warehouse_prefixes())


def _dead_under(root: str, names: Iterable[str], live_locations: Iterable[str]) -> list[Folder]:
    """The folders `root/<name>` that no live location overlaps and that hold bytes.

    A folder of 0 bytes is left out: the filer keeps a purged table's empty directories.
    """
    dead = dead_folders(live_locations, [f"{root}/{name}" for name in names])
    sizes = store.folder_sizes(dead)
    folders = []
    for path in dead:
        if sizes[path] > 0:
            files = store.metadata_files(path)
            folders.append(Folder(path, sizes[path], files[-1] if files else None))
    return folders


def find_dead(settings: Settings) -> list[Folder]:
    """The dead folders of `settings.warehouse` that hold bytes. Only reads.

    A view has a folder too, so a folder is live when a table or a view is there. The folders
    are listed before the tables and views, so one created in between cannot make its own
    folder look dead. Refuses a warehouse whose folder overlaps another warehouse's: that one's
    tables would look dead from here. Refuses a warehouse with nested namespaces too: the
    catalog's listing of tables and views reads only top-level ones.
    """
    prefixes = catalog.warehouse_prefixes()
    root = _folder_of(settings.warehouse, prefixes)
    shared = sorted(
        name
        for name, prefix in prefixes.items()
        if name != settings.warehouse and _overlaps(prefix, prefixes[settings.warehouse])
    )
    if shared:
        raise ValueError(
            f"Refused: the folder of {settings.warehouse} overlaps that of {', '.join(shared)}, "
            "whose tables would look dead. Nothing was changed."
        )
    names = store.entries(root)
    live = [
        catalog.table_location(settings, namespace, table)
        for namespace, table in catalog.tables(settings)
    ] + [
        catalog.view_location(settings, namespace, view)
        for namespace, view in catalog.views(settings)
    ]
    # Read after the tables, so a nested namespace made before the tables were read is seen.
    nested = [
        ".".join(levels)
        for namespace in catalog.namespaces(settings)
        for levels in catalog.child_namespaces(settings, namespace)
    ]
    if nested:
        raise ValueError(
            f"Refused: {settings.warehouse} has nested namespaces ({', '.join(nested)}), and "
            "only top-level ones are read here, so their tables would look dead. Nothing was "
            "changed."
        )
    return _dead_under(root, names, [store.to_filer_path(location) for location in live])


def find_deleted() -> list[Folder]:
    """The top-level folders of the bucket that no warehouse has as its prefix and that hold
    bytes: the folders of deleted warehouses. Only reads."""
    names = store.entries(store.BUCKET_ROOT)
    dead = [
        f"{store.BUCKET_ROOT}/{name}"
        for name in dead_prefixes(catalog.warehouse_prefixes().values(), names)
    ]
    sizes = store.folder_sizes(dead)
    return [Folder(path, sizes[path], None) for path in dead if sizes[path] > 0]


def wait_until_empty(folders: Iterable[str], timeout: float) -> None:
    """Poll until every folder holds 0 bytes; TimeoutError naming those that still hold some."""
    deadline = time.monotonic() + timeout
    pending = list(folders)
    while True:
        sizes = store.folder_sizes(pending)
        pending = [folder for folder in pending if sizes[folder] > 0]
        if not pending:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"The catalog's purge had not emptied {', '.join(pending)} after {timeout:g} s."
            )
        time.sleep(POLL_SECONDS)


def purge_tables(
    settings: Settings, *, wait: bool = True, timeout: float = 120.0, allow_main: bool = False
) -> int:
    """Drop every view, every table with purge, then every namespace of `settings.warehouse`.

    Returns the number of tables dropped. With `wait`, polls until the folders of those tables
    hold 0 bytes (their locations are read before the drop). It does not wait for the folders of
    tables dropped earlier: with purge, the catalog may still be deleting them; without, they
    stay. Refuses a warehouse on the read-only list. Refuses the main warehouse and the climate
    warehouse (`settings.climate_warehouse`) unless `allow_main`: the flag covers both. Takes no
    lock: the caller makes sure that nothing else writes to the warehouse.
    """
    _refuse_read_only(settings.warehouse, settings)
    if settings.warehouse == MAIN_WAREHOUSE and not allow_main:
        raise ValueError(
            f"Refused: {MAIN_WAREHOUSE} is the main warehouse, and this deletes every table in "
            "it with its files. Pass allow_main=True if you mean it. Nothing was changed."
        )
    if settings.warehouse == settings.climate_warehouse and not allow_main:
        raise ValueError(
            f"Refused: {settings.warehouse} is the climate warehouse "
            "(LAKEHOUSE_CLIMATE_WAREHOUSE), and this deletes every table in it with its files. "
            "Pass allow_main=True if you mean it. Nothing was changed."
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


def _reclaim_folder(settings: Settings, folder: Folder, name: str, timeout: float) -> None:
    """Register the folder's newest metadata file as `reclaim.<name>`, drop that table with
    purge, and wait until the folder holds 0 bytes.

    A table whose purge is still queued looks dead too, and its purge may delete the metadata
    file first. So if registering fails, the folder still counts once it empties by itself.
    """
    try:
        catalog.register_table(settings, NAMESPACE, name, store.to_s3_uri(folder.metadata_file))
    except catalog.CatalogError as err:
        failed = f"registering {folder.metadata_file} failed ({err})"
    else:
        failed = None
        # The purge deletes the location in the metadata file: it must be this folder.
        location = catalog.table_location(settings, NAMESPACE, name).rstrip("/")
        if location != store.to_s3_uri(folder.path):
            catalog.drop_table(settings, NAMESPACE, name, purge=False)
            raise RuntimeError(
                f"Refused: {folder.metadata_file} gives the table the location {location}, not "
                f"{folder.path}. {NAMESPACE}.{name} was dropped without purge."
            )
        catalog.drop_table(settings, NAMESPACE, name, purge=True)
    try:
        wait_until_empty([folder.path], timeout)
    except TimeoutError as err:
        if failed is None:
            raise
        raise TimeoutError(
            f"{folder.path} did not empty by itself in {timeout:g} s, and {failed}."
        ) from err


def _reclaim(settings: Settings, timeout: float) -> list[Folder]:
    """reclaim(apply=True) without the lock or the refusal of the read-only list."""
    folders = [folder for folder in find_dead(settings) if folder.metadata_file]
    if not folders:
        return []
    if NAMESPACE in catalog.namespaces(settings):
        raise RuntimeError(
            f"Refused: the namespace {NAMESPACE} already exists in {settings.warehouse}; an "
            'earlier reclaim may have stopped part-way. See docs/operations.md, "Reclaiming '
            'dead folders". Nothing was changed.'
        )
    catalog.create_namespace(settings, NAMESPACE)
    try:
        for n, folder in enumerate(folders):
            _reclaim_folder(settings, folder, f"r{n}", timeout)
    except BaseException:
        # Each registered table is dropped before the next is registered, so the namespace is
        # empty unless the catalog failed in between.
        with contextlib.suppress(catalog.CatalogError):
            catalog.drop_namespace(settings, NAMESPACE)
        raise
    catalog.drop_namespace(settings, NAMESPACE)
    return folders


def reclaim(settings: Settings, *, apply: bool, timeout: float = 600.0) -> list[Folder]:
    """The dead folders of `settings.warehouse`; with `apply`, those reclaimed.

    Without `apply`, the same as find_dead. With it: refuses a warehouse on the read-only list,
    holds the writer lock, and reclaims each dead folder that holds a metadata file, one at a
    time, waiting up to `timeout` seconds for each to hold 0 bytes. A folder without a metadata
    file is not touched. Returns the folders it emptied.
    """
    if not apply:
        return find_dead(settings)
    _refuse_read_only(settings.warehouse, settings)
    with writer_lock(settings):
        return _reclaim(settings, timeout)


def _create_warehouse(name: str) -> None:
    try:
        subprocess.run(
            [*CREATE_WAREHOUSE, name],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
            timeout=300,
        )
    except subprocess.CalledProcessError as err:
        raise RuntimeError(
            f"Could not create the warehouse {name} (exit {err.returncode}): {err.stderr.strip()}"
        ) from None


def _refuse_live(name: str) -> None:
    """ValueError when `name` is the main warehouse, a live warehouse, or is or overlaps a live
    warehouse's prefix. The main warehouse's prefix is `warehouse`, not its name
    (scripts/lakekeeper_setup.sh)."""
    prefixes = catalog.warehouse_prefixes()
    if name == MAIN_WAREHOUSE or name in prefixes or not dead_prefixes(prefixes.values(), [name]):
        raise ValueError(
            f"Refused: {name} is a live warehouse, or the folder of one. Nothing was changed."
        )


def reclaim_deleted_warehouse(name: str, settings: Settings, *, apply: bool) -> list[Folder]:
    """The dead folders under the bucket's top-level folder `name`; with `apply`, reclaimed.

    Refuses a name on the read-only list, and one that is a live warehouse or overlaps a live
    warehouse's prefix. Without `apply` it only reads the filer. With it, under the writer lock:
    refuses such a name again, creates a warehouse `name` (its prefix is `name`), reclaims its
    folders as `reclaim` does, and deletes the warehouse again, also when the reclaim fails. A
    warehouse that does not have the prefix `name` after the creation is not its own: it stops
    and leaves it.
    """
    _refuse_read_only(name, settings)
    if not WAREHOUSE_NAME.fullmatch(name):
        raise ValueError(f"Not a warehouse name (letters, digits, '_' and '-'): {name!r}")
    _refuse_live(name)
    root = f"{store.BUCKET_ROOT}/{name}"
    if not apply:
        return _dead_under(root, store.entries(root), [])
    target = replace(settings, warehouse=name)
    with writer_lock(settings):
        # Again: the lock can take minutes, and a warehouse of this name may appear meanwhile.
        _refuse_live(name)
        _create_warehouse(name)
        # The setup script exits 0 for a warehouse that exists, so this one may not be ours.
        if catalog.warehouse_prefixes().get(name) != name:
            raise RuntimeError(
                f"The warehouse {name} does not have the prefix {name}; it was left as it is."
            )
        try:
            emptied = _reclaim(target, timeout=600.0)
        except BaseException:
            with contextlib.suppress(catalog.CatalogError, LookupError):
                catalog.delete_warehouse(name)
            raise
        catalog.delete_warehouse(name)
    return emptied


def _report(folders: Sequence[Folder], what: str, *, deleted: bool = False) -> None:
    """One line per folder, then a count and a total. A folder of a deleted warehouse names the
    option that reclaims it; a table folder without a metadata file is for removal by hand."""
    for folder in folders:
        if deleted:
            name = folder.path.rsplit("/", 1)[-1]
            note = f"  (reclaim it with --deleted-warehouse {name} --apply)"
        else:
            note = "" if folder.metadata_file else "  (no metadata file: remove by hand)"
        print(f"{folder.bytes:>15,}  {folder.path}{note}")
    print(f"{len(folders)} {what}, {sum(folder.bytes for folder in folders):,} bytes")


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m mini_lakehouse.reclaim",
        description=(
            "List the dead folders of LAKEHOUSE_WAREHOUSE (default lakehouse), or of deleted "
            "warehouses; with --apply, have the catalog delete them."
        ),
    )
    parser.add_argument("--apply", action="store_true", help="reclaim them (default: list only)")
    parser.add_argument(
        "--deleted-warehouse",
        metavar="NAME",
        nargs="+",
        action="extend",
        default=[],
        help="the folders of the deleted warehouse NAME instead",
    )
    parser.add_argument(
        "--list-deleted",
        action="store_true",
        help="list the folders of deleted warehouses that hold bytes",
    )
    args = parser.parse_args(argv)
    if args.list_deleted and (args.apply or args.deleted_warehouse):
        parser.error("--list-deleted takes neither --apply nor --deleted-warehouse")
    try:
        return _command(args, Settings.from_env())
    except (ValueError, RuntimeError) as err:
        if not _says_enough(err):
            raise
        print(err, file=sys.stderr)
        return 2


def _says_enough(err: Exception) -> bool:
    """Whether the error's message is all the user needs: the reclaim's own refusals, which are
    plain ValueErrors and RuntimeErrors, a read-only warehouse, and the catalog's and the filer's
    errors. Any other subclass (a JSONDecodeError, say) is a bug and keeps its traceback."""
    return type(err) in (ValueError, RuntimeError) or isinstance(
        err, (ReadOnlyWarehouse, catalog.CatalogError, store.StoreError)
    )


def _command(args: argparse.Namespace, settings: Settings) -> int:
    """What `main` runs once the arguments are checked."""
    if args.list_deleted:
        _report(find_deleted(), "folders of deleted warehouses", deleted=True)
        return 0
    verb = "reclaimed" if args.apply else "dead (nothing was changed; --apply reclaims them)"
    for name in args.deleted_warehouse:
        print(f"Deleted warehouse {name}:")
        _report(reclaim_deleted_warehouse(name, settings, apply=args.apply), f"folders {verb}")
    if args.deleted_warehouse:
        return 0
    print(f"Warehouse {settings.warehouse}:")
    _report(reclaim(settings, apply=args.apply), f"folders {verb}")
    if args.apply:
        left = find_dead(settings)
        if left:
            print("Left:")
            _report(left, "folders left")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
