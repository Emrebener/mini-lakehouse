"""Resources shared by the assets: the lakehouse, NOAA's files, and dbt."""

import dataclasses
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import dagster as dg
import duckdb

from mini_lakehouse.dbt_project import dbt_resource
from mini_lakehouse.lakehouse import connect, writer_lock
from mini_lakehouse.settings import Settings
from mini_lakehouse.source import GhcnSource


class LakehouseResource(dg.ConfigurableResource):
    """The Iceberg catalog and the writer lock. A field left unset comes from the environment
    (Settings.from_env), read when a run uses the resource."""

    warehouse: str | None = None
    lock_path: str | None = None
    max_delete_share: float | None = None

    def settings(self) -> Settings:
        overrides: dict[str, object] = {}
        if self.warehouse is not None:
            overrides["warehouse"] = self.warehouse
        if self.lock_path is not None:
            overrides["lock_path"] = Path(self.lock_path)
        if self.max_delete_share is not None:
            overrides["max_delete_share"] = self.max_delete_share
        return dataclasses.replace(Settings.from_env(), **overrides)

    @contextmanager
    def writer(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """A lakehouse connection while this process holds the writer lock (spec 8.6).

        The lock is not reentrant: take it once per asset.
        """
        settings = self.settings()
        with writer_lock(settings):
            con = connect(settings)
            try:
                yield con
            finally:
                con.close()


class GhcnSourceResource(dg.ConfigurableResource):
    """Where NOAA's files are read. Unset: GHCN_SOURCE_ROOT, else NOAA's public bucket."""

    root: str | None = None

    def get(self) -> GhcnSource:
        return GhcnSource(self.root or Settings.from_env().source_root)


@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(
        resources={
            "lakehouse": LakehouseResource(),
            "source": GhcnSourceResource(),
            "dbt": dbt_resource(),
        }
    )
