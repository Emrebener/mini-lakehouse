import dataclasses
import uuid

import pytest

from mini_lakehouse import catalog, store
from mini_lakehouse.lakehouse import connect
from mini_lakehouse.reclaim import purge_tables, warehouse_folder
from mini_lakehouse.settings import Settings
from tests.support.ghcn_fixture import make_source

from .conftest import create_warehouse, load_raw, wait_until

pytestmark = pytest.mark.integration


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
