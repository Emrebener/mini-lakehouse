import dataclasses

import pytest

from mini_lakehouse import reclaim
from mini_lakehouse.settings import Settings
from mini_lakehouse.spark_runtime import ReadOnlyWarehouse


def test_purge_tables_refuses_a_read_only_warehouse(monkeypatch, tmp_path):
    def no_call(*args, **kwargs):
        raise AssertionError("the catalog was called")

    monkeypatch.setattr(reclaim.catalog, "rest", no_call)
    S = dataclasses.replace(
        Settings.from_env(),
        warehouse="lakehouse_full",
        read_only_warehouses=("lakehouse_full",),
        lock_path=tmp_path / "lock",
    )
    with pytest.raises(ReadOnlyWarehouse, match="lakehouse_full"):
        reclaim.purge_tables(S)
