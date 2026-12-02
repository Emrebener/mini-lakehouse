"""Transform: every dbt model becomes a Dagster asset, and every dbt test an asset check."""

from collections.abc import Mapping
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, dbt_assets

from mini_lakehouse.dbt_project import DBT_PROJECT, dbt_environment
from mini_lakehouse.dbt_runtime import check_driver
from mini_lakehouse.defs.automation import DBT_AFTER_UPSTREAM
from mini_lakehouse.defs.resources import LakehouseResource
from mini_lakehouse.lakehouse import writer_lock


class LakehouseDbtTranslator(DagsterDbtTranslator):
    """Asset keys stay the default, [schema, name]; the dbt source `raw` resolves to raw/..."""

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        return "transform"

    def get_automation_condition(
        self, dbt_resource_props: Mapping[str, Any]
    ) -> dg.AutomationCondition | None:
        return DBT_AFTER_UPSTREAM


@dbt_assets(
    manifest=DBT_PROJECT.manifest_path,
    project=DBT_PROJECT,
    dagster_dbt_translator=LakehouseDbtTranslator(),
)
def lakehouse_dbt_assets(
    context: dg.AssetExecutionContext, dbt: DbtCliResource, lakehouse: LakehouseResource
):
    settings = lakehouse.settings()
    check_driver()
    # One writer at a time (spec 8.6). Not run_dbt: it takes the lock itself, and the lock is
    # not reentrant. The build runs while its events stream, so the lock covers the stream.
    with writer_lock(settings):
        with dbt_environment(settings):
            invocation = dbt.cli(["build"], context=context)
        # Dagster passes the selected subset to dbt, so this runs only what was asked for.
        yield from invocation.stream()
