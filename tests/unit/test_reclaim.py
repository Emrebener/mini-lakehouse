import dataclasses
import json

import pytest

from mini_lakehouse import reclaim, spark_runtime
from mini_lakehouse.lakehouse import writer_lock
from mini_lakehouse.reclaim import dead_folders, dead_prefixes, reclaim_deleted_warehouse
from mini_lakehouse.settings import ReadOnlyWarehouse, Settings

R = "/buckets/lakehouse/w"


@pytest.fixture
def S(tmp_path):
    return dataclasses.replace(
        Settings.from_env(),
        warehouse="w1",
        read_only_warehouses=("lakehouse_full",),
        lock_path=tmp_path / "lock",
    )


@pytest.fixture
def no_catalog(monkeypatch):
    """Fails the test if anything calls the catalog's REST API or the management API."""

    def no_call(*args, **kwargs):
        raise AssertionError("the catalog was called")

    monkeypatch.setattr(reclaim.catalog, "_call", no_call)


@pytest.fixture
def no_create(monkeypatch):
    """Fails the test if the reclaim creates a warehouse (`docker compose run lakekeeper-setup`)."""

    def no_call(name):
        raise AssertionError(f"a warehouse {name} was created")

    monkeypatch.setattr(reclaim, "_create_warehouse", no_call)


def fail(*args, **kwargs):
    raise AssertionError("must not be called")


DEAD = reclaim.Folder(f"{R}/dead", 10, f"{R}/dead/metadata/00001-x.gz.metadata.json")
LOCATION_TAKEN = (
    '{"error":{"message":"Location overlaps the location of a dropped table","type":'
    '"LocationAlreadyTaken","code":409}}'
)


class FakeCatalog:
    """Stands in for the catalog calls that reclaim(apply=True) makes, and records them.

    `existing` are the namespaces there before; `register_error` is raised by register_table;
    `location` is what table_location answers (by default, the registered folder).
    """

    def __init__(self, monkeypatch):
        self.calls = []
        self.existing = []
        self.register_error = None
        self.location = None
        for name in (
            "namespaces",
            "create_namespace",
            "drop_namespace",
            "register_table",
            "table_location",
            "drop_table",
        ):
            monkeypatch.setattr(reclaim.catalog, name, getattr(self, name))

    def namespaces(self, settings):
        return list(self.existing)

    def create_namespace(self, settings, namespace):
        self.calls.append(("create_namespace", namespace))

    def drop_namespace(self, settings, namespace):
        self.calls.append(("drop_namespace", namespace))

    def register_table(self, settings, namespace, name, metadata_location):
        self.calls.append(("register_table", namespace, name, metadata_location))
        if self.register_error:
            raise self.register_error
        self.registered = metadata_location.split("/metadata/")[0]

    def table_location(self, settings, namespace, name):
        return self.location or self.registered

    def drop_table(self, settings, namespace, table, *, purge):
        self.calls.append(("drop_table", namespace, table, purge))

    def drops(self):
        return [call for call in self.calls if call[0] == "drop_table"]


@pytest.fixture
def fake_catalog(monkeypatch):
    """The catalog faked, the one dead folder DEAD, and no wait between polls."""
    monkeypatch.setattr(reclaim, "find_dead", lambda settings: [DEAD])
    monkeypatch.setattr(reclaim, "POLL_SECONDS", 0)
    return FakeCatalog(monkeypatch)


def sizes(*answers):
    """A stand-in for store.folder_sizes that answers each call with the next size."""
    pending = iter(answers)
    return lambda paths: {path: next(pending) for path in paths}


def test_a_folder_is_dead_when_no_table_lives_there():
    live = [f"{R}/t1", f"{R}/t2"]
    assert dead_folders(live, [f"{R}/t1", f"{R}/t2", f"{R}/x", f"{R}/y"]) == [f"{R}/x", f"{R}/y"]
    assert dead_folders(live, [f"{R}/t1"]) == []
    assert dead_folders([f"{R}/t1/"], [f"{R}/t1"]) == []  # a trailing slash is the same folder


def test_a_folder_that_holds_or_lies_in_a_live_location_is_not_dead():
    assert dead_folders([f"{R}/ns/t1"], [f"{R}/ns", f"{R}/n"]) == [f"{R}/n"]
    assert dead_folders([R], [f"{R}/x"]) == []


def test_a_top_level_folder_is_dead_when_no_warehouse_has_its_prefix():
    assert dead_prefixes(
        ["warehouse", "lakehouse_full"], ["warehouse", "lakehouse_full", "test_0064e624"]
    ) == ["test_0064e624"]
    assert dead_prefixes(["a/b"], ["a", "ab"]) == ["ab"]


def test_deleted_warehouse_mode_refuses_a_live_or_read_only_name(
    monkeypatch, S, no_catalog, no_create
):
    monkeypatch.setattr(
        reclaim.catalog,
        "warehouse_prefixes",
        lambda: {"lakehouse": "warehouse", "lakehouse_full": "lakehouse_full"},
    )
    for name in ("lakehouse", "lakehouse_full"):
        with pytest.raises(ReadOnlyWarehouse if name == "lakehouse_full" else ValueError):
            reclaim_deleted_warehouse(name, S, apply=True)


def test_deleted_warehouse_mode_refuses_a_live_warehouses_prefix(
    monkeypatch, S, no_catalog, no_create
):
    # A warehouse named `warehouse` would get the main warehouse's prefix, and every table
    # folder there would look dead to it.
    monkeypatch.setattr(reclaim.catalog, "warehouse_prefixes", lambda: {"lakehouse": "warehouse"})
    for apply in (False, True):
        with pytest.raises(ValueError, match="warehouse"):
            reclaim_deleted_warehouse("warehouse", S, apply=apply)
    # The main warehouse's name is refused even where it is no live warehouse: its prefix
    # would be `warehouse`, not its name.
    monkeypatch.setattr(reclaim.catalog, "warehouse_prefixes", dict)
    with pytest.raises(ValueError, match="lakehouse"):
        reclaim_deleted_warehouse("lakehouse", S, apply=True)


def test_deleted_warehouse_mode_checks_the_name_again_under_the_lock(
    monkeypatch, S, no_catalog, no_create
):
    # The lock can wait 10 minutes; a warehouse of that name may appear meanwhile.
    answers = iter([{}, {"test_x": "elsewhere"}])
    monkeypatch.setattr(reclaim.catalog, "warehouse_prefixes", lambda: next(answers))
    monkeypatch.setattr(reclaim.catalog, "delete_warehouse", fail)
    with pytest.raises(ValueError, match="test_x"):
        reclaim_deleted_warehouse("test_x", S, apply=True)


def test_a_warehouse_created_with_another_prefix_is_left_alone(monkeypatch, S, no_catalog):
    # The setup script exits 0 when the warehouse exists, so it may not be the reclaim's own.
    answers = iter([{}, {}, {"test_x": "elsewhere"}])
    monkeypatch.setattr(reclaim.catalog, "warehouse_prefixes", lambda: next(answers))
    created = []
    monkeypatch.setattr(reclaim, "_create_warehouse", created.append)
    monkeypatch.setattr(reclaim.catalog, "delete_warehouse", fail)
    monkeypatch.setattr(reclaim, "_reclaim", fail)
    with pytest.raises(RuntimeError, match="prefix"):
        reclaim_deleted_warehouse("test_x", S, apply=True)
    assert created == ["test_x"]


def test_find_dead_refuses_a_warehouse_with_nested_namespaces(monkeypatch, S):
    # catalog.tables and catalog.views read top-level namespaces only.
    monkeypatch.setattr(reclaim.catalog, "warehouse_prefixes", lambda: {"w1": "w"})
    monkeypatch.setattr(reclaim.store, "entries", lambda path: ["t1", "x"])
    monkeypatch.setattr(reclaim.catalog, "tables", lambda s: [("d", "t1")])
    monkeypatch.setattr(reclaim.catalog, "views", lambda s: [])
    monkeypatch.setattr(reclaim.catalog, "table_location", lambda s, ns, t: "s3://lakehouse/w/t1")
    monkeypatch.setattr(reclaim.catalog, "namespaces", lambda s: ["d", "e"])
    monkeypatch.setattr(
        reclaim.catalog, "child_namespaces", lambda s, ns: [["d", "n"]] if ns == "d" else []
    )
    monkeypatch.setattr(reclaim.store, "folder_sizes", fail)
    with pytest.raises(ValueError, match=r"d\.n"):
        reclaim.find_dead(S)


def test_a_dead_folder_is_registered_dropped_with_purge_and_waited_for(
    monkeypatch, S, fake_catalog
):
    monkeypatch.setattr(reclaim.store, "folder_sizes", sizes(10, 0))
    assert reclaim.reclaim(S, apply=True) == [DEAD]
    assert fake_catalog.calls == [
        ("create_namespace", "reclaim"),
        (
            "register_table",
            "reclaim",
            "r0",
            "s3://lakehouse/w/dead/metadata/00001-x.gz.metadata.json",
        ),
        ("drop_table", "reclaim", "r0", True),
        ("drop_namespace", "reclaim"),
    ]


def test_a_table_registered_with_another_location_is_dropped_without_purge(
    monkeypatch, S, fake_catalog
):
    fake_catalog.location = "s3://lakehouse/w/live_table"
    monkeypatch.setattr(reclaim.store, "folder_sizes", fail)
    with pytest.raises(RuntimeError, match="live_table"):
        reclaim.reclaim(S, apply=True)
    assert fake_catalog.drops() == [("drop_table", "reclaim", "r0", False)]
    assert fake_catalog.calls[-1] == ("drop_namespace", "reclaim")


def test_a_folder_that_does_not_register_but_empties_counts(monkeypatch, S, fake_catalog):
    # A table whose purge is still queued: the catalog refuses the registration, and the queued
    # purge empties the folder.
    fake_catalog.register_error = reclaim.catalog.CatalogError(409, LOCATION_TAKEN)
    monkeypatch.setattr(reclaim.store, "folder_sizes", sizes(10, 10, 0))
    assert reclaim.reclaim(S, apply=True) == [DEAD]
    assert fake_catalog.drops() == []


def test_a_folder_that_neither_registers_nor_empties_is_named(monkeypatch, S, fake_catalog):
    fake_catalog.register_error = reclaim.catalog.CatalogError(409, LOCATION_TAKEN)
    monkeypatch.setattr(reclaim.store, "folder_sizes", lambda paths: dict.fromkeys(paths, 10))
    with pytest.raises(TimeoutError) as raised:
        reclaim.reclaim(S, apply=True, timeout=0)
    assert DEAD.path in str(raised.value) and "LocationAlreadyTaken" in str(raised.value)
    assert fake_catalog.drops() == []
    assert fake_catalog.calls[-1] == ("drop_namespace", "reclaim")


def test_reclaim_refuses_to_start_when_its_namespace_exists(monkeypatch, S, fake_catalog):
    fake_catalog.existing = ["raw", "reclaim"]
    monkeypatch.setattr(reclaim.store, "folder_sizes", fail)
    with pytest.raises(RuntimeError, match="already exists"):
        reclaim.reclaim(S, apply=True)
    assert fake_catalog.calls == []


def test_reclaim_refuses_a_read_only_warehouse(S, no_catalog):
    with pytest.raises(ReadOnlyWarehouse):
        reclaim.reclaim(dataclasses.replace(S, warehouse="lakehouse_full"), apply=True)


def test_reclaim_holds_the_writer_lock_when_it_applies(monkeypatch, S):
    def assert_locked(settings):
        with pytest.raises(TimeoutError), writer_lock(S, timeout_seconds=0.2):
            pass
        return []

    monkeypatch.setattr(reclaim, "find_dead", assert_locked)
    assert reclaim.reclaim(S, apply=True) == []


def test_reclaim_refuses_a_warehouse_that_shares_its_folder(monkeypatch, S):
    monkeypatch.setattr(reclaim.catalog, "warehouse_prefixes", lambda: {"w1": "a", "w2": "a/b"})
    with pytest.raises(ValueError, match="w2"):
        reclaim.find_dead(S)


def test_purge_tables_refuses_a_read_only_warehouse(no_catalog, S):
    with pytest.raises(ReadOnlyWarehouse, match="lakehouse_full"):
        reclaim.purge_tables(dataclasses.replace(S, warehouse="lakehouse_full"))


def test_purge_tables_refuses_the_main_warehouse_unless_allowed(no_catalog, S):
    main = dataclasses.replace(S, warehouse="lakehouse")
    with pytest.raises(ValueError, match="allow_main=True"):
        reclaim.purge_tables(main)
    with pytest.raises(AssertionError, match="the catalog was called"):  # it went on to the catalog
        reclaim.purge_tables(main, allow_main=True)


def test_purge_tables_refuses_the_climate_warehouse_unless_allowed(no_catalog, S):
    # Its tables come from an 80-minute run of the climate job over the full history.
    climate = dataclasses.replace(
        S, warehouse="lakehouse_climate", climate_warehouse="lakehouse_climate"
    )
    with pytest.raises(ValueError, match="climate warehouse.*allow_main=True"):
        reclaim.purge_tables(climate)
    with pytest.raises(AssertionError, match="the catalog was called"):  # it went on to the catalog
        reclaim.purge_tables(climate, allow_main=True)
    # The setting names the climate warehouse, whatever its name.
    other = dataclasses.replace(S, warehouse="w1", climate_warehouse="w1")
    with pytest.raises(ValueError, match="climate warehouse"):
        reclaim.purge_tables(other)


def test_purge_tables_timeout_names_the_folder_that_did_not_empty(monkeypatch, S):
    monkeypatch.setattr(reclaim.catalog, "views", lambda s: [])
    monkeypatch.setattr(reclaim.catalog, "tables", lambda s: [("d", "emptied"), ("d", "stuck")])
    monkeypatch.setattr(
        reclaim.catalog, "table_location", lambda s, ns, t: f"s3://lakehouse/w/{t}_folder"
    )
    monkeypatch.setattr(reclaim.catalog, "drop_table", lambda *a, **k: None)
    monkeypatch.setattr(reclaim.catalog, "namespaces", lambda s: [])
    monkeypatch.setattr(
        reclaim.store,
        "folder_sizes",
        lambda paths: {p: (5 if p.endswith("stuck_folder") else 0) for p in paths},
    )
    with pytest.raises(TimeoutError) as raised:
        reclaim.purge_tables(S, timeout=0)
    assert f"{R}/stuck_folder" in str(raised.value)
    assert "emptied_folder" not in str(raised.value)


def test_the_command_only_lists_unless_given_apply(monkeypatch, capsys):
    calls = []

    def fake_reclaim(settings, *, apply):
        calls.append(apply)
        return [reclaim.Folder(f"{R}/x", 1234, None)]

    monkeypatch.setattr(reclaim, "reclaim", fake_reclaim)
    assert reclaim.main([]) == 0
    assert calls == [False]
    out = capsys.readouterr().out
    assert f"1,234  {R}/x  (no metadata file: remove by hand)" in out
    assert "nothing was changed" in out
    with pytest.raises(SystemExit):
        reclaim.main(["--list-deleted", "--apply"])


def test_list_deleted_points_each_folder_at_the_deleted_warehouse_mode(monkeypatch, capsys):
    monkeypatch.setattr(
        reclaim,
        "find_deleted",
        lambda: [reclaim.Folder("/buckets/lakehouse/test_0064e624", 293535, None)],
    )
    assert reclaim.main(["--list-deleted"]) == 0
    out = capsys.readouterr().out
    assert (
        "293,535  /buckets/lakehouse/test_0064e624  "
        "(reclaim it with --deleted-warehouse test_0064e624 --apply)"
    ) in out
    assert "by hand" not in out


@pytest.mark.parametrize(
    "refusal",
    [
        ValueError("Refused: lakehouse is a live warehouse, or the folder of one."),
        RuntimeError("Refused: the namespace reclaim already exists in w1."),
        ReadOnlyWarehouse("Refused: the read-only list holds lakehouse_full."),
    ],
)
def test_the_command_prints_a_refusal_as_one_line_and_exits_2(monkeypatch, capsys, refusal):
    def refuse(settings, *, apply):
        raise refusal

    monkeypatch.setattr(reclaim, "reclaim", refuse)
    assert reclaim.main(["--apply"]) == 2
    assert capsys.readouterr().err.splitlines() == [str(refusal)]  # no traceback


def test_the_command_prints_its_own_refusal_of_a_read_only_warehouse(monkeypatch, S, capsys):
    full = dataclasses.replace(S, warehouse="lakehouse_full")
    monkeypatch.setattr(reclaim.Settings, "from_env", lambda: full)
    assert reclaim.main(["--apply"]) == 2
    assert capsys.readouterr().err == (
        "Refused: the read-only list (LAKEHOUSE_READ_ONLY_WAREHOUSES) holds lakehouse_full. "
        "Nothing was changed.\n"
    )


def test_read_only_warehouse_is_still_importable_from_the_spark_runtime():
    assert spark_runtime.ReadOnlyWarehouse is ReadOnlyWarehouse


def test_the_command_lets_a_bug_keep_its_traceback(monkeypatch):
    """Only the reclaim's own refusals and the catalog's and filer's errors become one line. A
    subclass such as JSONDecodeError is a bug in the code, and must not be hidden."""

    def broken(settings, *, apply):
        raise json.JSONDecodeError("Expecting value", "", 0)

    monkeypatch.setattr(reclaim, "reclaim", broken)
    with pytest.raises(json.JSONDecodeError):
        reclaim.main(["--apply"])
