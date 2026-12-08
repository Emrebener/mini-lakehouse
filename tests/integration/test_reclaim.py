import dataclasses
import uuid

import pytest

from mini_lakehouse import catalog, reclaim, store
from mini_lakehouse.lakehouse import connect
from mini_lakehouse.reclaim import purge_tables, reclaim_deleted_warehouse, warehouse_folder
from mini_lakehouse.settings import Settings
from tests.support.ghcn_fixture import make_source

from .conftest import (
    create_warehouse,
    load_raw,
    purge_test_warehouse,
    reset_lake,
    wait_until,
)

pytestmark = pytest.mark.integration


def throwaway_settings(tmp_path) -> Settings:
    """A new warehouse `test_<8 hex>`, created, and settings for it."""
    name = f"test_{uuid.uuid4().hex[:8]}"
    create_warehouse(name)
    return dataclasses.replace(
        Settings.from_env(), warehouse=name, max_delete_share=1.0, lock_path=tmp_path / "lock"
    )


@pytest.fixture
def own_settings(tmp_path):
    """A warehouse of the test's own, so no other test's dead folder is in it; removed after."""
    settings = throwaway_settings(tmp_path)
    try:
        yield settings
    finally:
        try:
            purge_tables(settings)
            reclaim.reclaim(settings, apply=True)
        finally:
            catalog.delete_warehouse(settings.warehouse)


@pytest.fixture
def own_lake(own_settings):
    con = connect(own_settings)
    yield con
    con.close()


def test_purge_tables_leaves_an_empty_folder(tmp_path):
    name = f"test_{uuid.uuid4().hex[:8]}"
    create_warehouse(name)
    settings = dataclasses.replace(
        Settings.from_env(), warehouse=name, max_delete_share=1.0, lock_path=tmp_path / "lock"
    )
    try:
        con = connect(settings)
        load_raw(con, make_source(tmp_path / "src"))
        con.execute("CREATE TABLE lake.raw.never_written (x INTEGER)")
        con.close()
        assert store.folder_bytes(warehouse_folder(settings)) > 0
        assert purge_tables(settings) == 6
        assert store.folder_bytes(warehouse_folder(settings)) == 0
        assert catalog.namespaces(settings) == []
    finally:
        catalog.delete_warehouse(name)


def test_a_warehouse_is_deleted_once_its_purges_finish(tmp_path):
    # Lakekeeper refuses to delete a warehouse while a purge of its tables is unfinished.
    name = f"test_{uuid.uuid4().hex[:8]}"
    create_warehouse(name)
    settings = dataclasses.replace(Settings.from_env(), warehouse=name, lock_path=tmp_path / "lock")
    try:
        con = connect(settings)
        con.execute("CREATE SCHEMA lake.d")
        con.execute("CREATE TABLE lake.d.t AS SELECT 1 AS x")
        con.close()
        folder = store.to_filer_path(catalog.table_location(settings, "d", "t"))
        assert purge_tables(settings, wait=False) == 1
    finally:
        catalog.delete_warehouse(name)
    assert name not in catalog.warehouse_prefixes()
    assert store.folder_bytes(folder) == 0


def test_duckdbs_drop_asks_for_no_purge_and_the_catalogs_does(lake, test_settings):
    lake.execute("CREATE SCHEMA lake.d")
    for t in ("a", "b"):
        lake.execute(f"CREATE TABLE lake.d.{t} AS SELECT 1 AS x")
    a = store.to_filer_path(catalog.table_location(test_settings, "d", "a"))
    b = store.to_filer_path(catalog.table_location(test_settings, "d", "b"))
    lake.execute("DROP TABLE lake.d.a")
    catalog.drop_table(test_settings, "d", "b", purge=True)
    wait_until(lambda: store.folder_bytes(b) == 0, timeout=60)
    assert store.folder_bytes(a) > 0


# In a warehouse of its own: the session's warehouse holds the dead folders of other tests.
def test_a_table_dropped_by_duckdb_is_found_and_reclaimed(own_lake, own_settings):
    own_lake.execute("CREATE SCHEMA lake.d")
    own_lake.execute("CREATE TABLE lake.d.gone AS SELECT range AS x FROM range(100)")
    own_lake.execute("CREATE TABLE lake.d.kept AS SELECT 1 AS x")
    own_lake.execute("CREATE TABLE lake.d.empty (x INTEGER)")
    gone = store.to_filer_path(catalog.table_location(own_settings, "d", "gone"))
    own_lake.execute("DROP TABLE lake.d.gone")
    found = reclaim.find_dead(own_settings)
    assert [f.path for f in found] == [gone] and found[0].bytes > 0 and found[0].metadata_file
    assert reclaim.reclaim(own_settings, apply=False) == found  # a dry run changes nothing
    assert store.folder_bytes(gone) > 0
    assert [f.path for f in reclaim.reclaim(own_settings, apply=True)] == [gone]
    assert store.folder_bytes(gone) == 0
    assert reclaim.find_dead(own_settings) == []
    assert "reclaim" not in catalog.namespaces(own_settings)
    assert own_lake.execute("SELECT count(*) FROM lake.d.kept").fetchone() == (1,)
    assert own_lake.execute("SELECT count(*) FROM lake.d.empty").fetchone() == (0,)


def test_a_live_views_folder_is_not_dead(own_lake, own_settings):
    # A view has a folder of its own under the warehouse's prefix, with a metadata file.
    own_lake.execute("CREATE SCHEMA lake.d")
    own_lake.execute("CREATE VIEW lake.d.v AS SELECT 1 AS x")
    assert reclaim.find_dead(own_settings) == []


def test_a_folder_whose_purge_is_still_queued_counts_as_emptied(own_lake, own_settings):
    # Until the catalog's purge task has run, a dropped table's folder looks dead: it holds bytes
    # and a metadata file, and no table lives there. Whether the reclaim finds it full, half
    # deleted or empty depends on when the task runs; each must end in an empty folder.
    own_lake.execute("CREATE SCHEMA lake.d")
    own_lake.execute("CREATE TABLE lake.d.t AS SELECT range AS x FROM range(100)")
    folder = store.to_filer_path(catalog.table_location(own_settings, "d", "t"))
    catalog.drop_table(own_settings, "d", "t", purge=True)
    assert [f.path for f in reclaim.reclaim(own_settings, apply=True)] in ([folder], [])
    assert store.folder_bytes(folder) == 0
    assert reclaim.find_dead(own_settings) == []


def test_a_warehouse_with_nested_namespaces_is_refused(own_settings):
    # The catalog lists a nested namespace only under its parent, so its tables would look dead.
    catalog.create_namespace(own_settings, "d")
    catalog.rest(own_settings, "/namespaces", "POST", {"namespace": ["d", "n"]})
    try:
        assert catalog.namespaces(own_settings) == ["d"]
        assert catalog.child_namespaces(own_settings, "d") == [["d", "n"]]
        with pytest.raises(ValueError, match=r"d\.n"):
            reclaim.find_dead(own_settings)
    finally:
        # A multi-level namespace goes into a path with its levels joined by 0x1F.
        catalog.rest(own_settings, "/namespaces/d%1Fn", "DELETE")


def test_the_catalog_refuses_to_register_a_live_tables_metadata(lake, test_settings):
    lake.execute("CREATE SCHEMA lake.d")
    lake.execute("CREATE TABLE lake.d.live AS SELECT 1 AS x")
    folder = store.to_filer_path(catalog.table_location(test_settings, "d", "live"))
    newest = store.to_s3_uri(store.metadata_files(folder)[-1])
    with pytest.raises(catalog.CatalogError):
        catalog.register_table(test_settings, "d", "again", newest)


def test_a_deleted_warehouses_folder_is_reclaimed(tmp_path):
    # create test_<hex>, load_raw, drop every table with DuckDB (reset_lake), delete the warehouse:
    # its folder still holds bytes. Then reclaim_deleted_warehouse(name, settings, apply=True)
    # leaves 0 bytes and no warehouse of that name.
    settings = throwaway_settings(tmp_path)
    name = settings.warehouse
    folder = warehouse_folder(settings)
    try:
        con = connect(settings)
        load_raw(con, make_source(tmp_path / "src"))
        reset_lake(con)
        con.close()
        catalog.delete_warehouse(name)
        assert name not in catalog.warehouse_prefixes()
        held = store.folder_bytes(folder)
        assert held > 0
        assert folder in [f.path for f in reclaim.find_deleted()]

        listed = reclaim_deleted_warehouse(name, settings, apply=False)
        assert sum(f.bytes for f in listed) == held and all(f.metadata_file for f in listed)
        assert name not in catalog.warehouse_prefixes()  # a dry run creates no warehouse

        assert reclaim_deleted_warehouse(name, settings, apply=True) == listed
        assert store.folder_bytes(folder) == 0
        assert name not in catalog.warehouse_prefixes()
        assert folder not in [f.path for f in reclaim.find_deleted()]
    finally:
        if name in catalog.warehouse_prefixes():
            purge_tables(settings)
            catalog.delete_warehouse(name)


@pytest.mark.parametrize("name", ["lakehouse", "lakehouse_climate", "lakehouse_full", "practice"])
def test_the_fixtures_purge_only_a_test_warehouse(name):
    """The fixtures pass allow_main=True, because the test warehouse is their climate warehouse
    too; so they check the name themselves, before anything is asked of the catalog."""
    settings = dataclasses.replace(Settings.from_env(), warehouse=name)
    with pytest.raises(AssertionError, match="test_"):
        purge_test_warehouse(settings)
