import dataclasses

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


def test_deleted_warehouse_mode_refuses_a_live_or_read_only_name(monkeypatch, S):
    monkeypatch.setattr(
        reclaim.catalog,
        "warehouse_prefixes",
        lambda: {"lakehouse": "warehouse", "lakehouse_full": "lakehouse_full"},
    )
    for name in ("lakehouse", "lakehouse_full"):
        with pytest.raises(ReadOnlyWarehouse if name == "lakehouse_full" else ValueError):
            reclaim_deleted_warehouse(name, S, apply=True)


def test_deleted_warehouse_mode_refuses_a_live_warehouses_prefix(monkeypatch, S):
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


def test_read_only_warehouse_is_still_importable_from_the_spark_runtime():
    assert spark_runtime.ReadOnlyWarehouse is ReadOnlyWarehouse
