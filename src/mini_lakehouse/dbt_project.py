"""The dbt project as Dagster sees it, and how Dagster starts dbt.

Kept outside defs/ so tests can parse the project before they import the dbt assets.
"""

import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from dagster_dbt import DbtCliResource, DbtProject

from mini_lakehouse.dbt_runtime import DBT_PROJECT_DIR, dbt_env
from mini_lakehouse.settings import Settings

DBT_PROJECT = DbtProject(project_dir=DBT_PROJECT_DIR)

# The venv's dbt, as run_dbt uses. Left to itself, dagster-dbt takes `dbtf` or `dbt` from PATH.
DBT_EXECUTABLE = Path(sys.executable).parent / "dbt"


def dbt_resource() -> DbtCliResource:
    return DbtCliResource(project_dir=DBT_PROJECT, dbt_executable=str(DBT_EXECUTABLE))


@contextmanager
def dbt_environment(settings: Settings) -> Iterator[None]:
    """Apply dbt_env(settings) to os.environ inside the block, and undo it afterwards.

    DbtCliResource.cli has no env parameter: it starts dbt (and `dbt --version` before it) with a
    copy of os.environ. So every `.cli(...)` call goes inside this block. The process is started
    by the time `.cli` returns, so streaming its events can happen outside.
    """
    changes = {k: v for k, v in dbt_env(settings).items() if os.environ.get(k) != v}
    saved = {k: os.environ.get(k) for k in changes}
    os.environ.update(changes)
    try:
        yield
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def prepare(settings: Settings) -> None:
    """Write target/manifest.json with `dbt parse`, as DbtProject's own preparer does, but with
    the venv's dbt and dbt_env. Parsing reads no data and loads no DuckDB driver."""
    with dbt_environment(settings):
        invocation = dbt_resource().cli(["parse", "--quiet"], target_path=DBT_PROJECT.target_path)
    invocation.wait()


# Every `dg` command (dev, launch, check, list) sets DAGSTER_IS_DEV_CLI, so it parses whenever it
# loads the code location and dbt edits show up. Any other process parses only if there is no
# manifest yet.
if DBT_PROJECT.preparer.using_dagster_dev() or not DBT_PROJECT.manifest_path.exists():
    prepare(Settings.from_env())
