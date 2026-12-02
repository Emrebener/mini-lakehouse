"""Run dbt against the same DuckDB version as the Python pipeline.

dbt-oss downloads its own DuckDB 1.5.4 driver unless an ADBC driver manifest named `duckdb`
is on ADBC_DRIVER_PATH. Tables that 1.5.4 updates or deletes rows in cannot be read by
DuckDB 2.0.1, so the manifest points at the official 2.0.1 library and `check_driver`
fails fast when the library and the Python package disagree.
"""

import ctypes
import os
import subprocess
import sys
import tomllib
from collections.abc import Sequence
from pathlib import Path

import duckdb

from mini_lakehouse.lakehouse import writer_lock
from mini_lakehouse.settings import REPO_ROOT, Settings

DRIVER_DIR = REPO_ROOT / ".drivers"
MANIFEST_DIR = DRIVER_DIR / "manifests"
DBT_PROJECT_DIR = REPO_ROOT / "dbt_project"


class DriverMismatch(RuntimeError):
    pass


def library_version(path: Path) -> str:
    """The DuckDB version of a libduckdb shared library, without the leading `v`."""
    library = ctypes.CDLL(str(path))
    library.duckdb_library_version.restype = ctypes.c_char_p
    return library.duckdb_library_version().decode().removeprefix("v")


def check_driver(manifest_dir: Path = MANIFEST_DIR) -> None:
    """Raise DriverMismatch unless the manifest names a libduckdb of the Python package's version."""
    manifest = manifest_dir / "duckdb.toml"
    if not manifest.is_file():
        raise DriverMismatch(f"No DuckDB driver manifest at {manifest}. Run `make setup`.")
    try:
        library = Path(tomllib.loads(manifest.read_text())["Driver"]["shared"]["linux_amd64"])
    except (tomllib.TOMLDecodeError, KeyError, TypeError) as err:
        raise DriverMismatch(
            f"{manifest} is not a usable driver manifest. Run `make setup`."
        ) from err
    if not library.is_file():
        raise DriverMismatch(f"{manifest} names {library}, which is missing. Run `make setup`.")
    try:
        found = library_version(library)
    except (OSError, AttributeError) as err:
        raise DriverMismatch(
            f"{library} cannot be loaded as DuckDB ({err}). Run `make setup`."
        ) from err
    if found != duckdb.__version__:
        raise DriverMismatch(
            f"dbt would use DuckDB {found} ({library}) but Python uses DuckDB "
            f"{duckdb.__version__}. Run `make setup`."
        )


def dbt_env(settings: Settings) -> dict[str, str]:
    return {
        **os.environ,
        "ADBC_DRIVER_PATH": str(MANIFEST_DIR),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_DISABLE_VERSION_CHECK": "true",
        "LAKEHOUSE_CATALOG_URI": settings.catalog_uri,
        "LAKEHOUSE_WAREHOUSE": settings.warehouse,
        "LAKEHOUSE_MEMORY_LIMIT": settings.memory_limit,
    }


def run_dbt(args: Sequence[str], settings: Settings) -> subprocess.CompletedProcess[str]:
    """Run dbt in the project under the writer lock. A non-zero exit does not raise.

    The lock is not reentrant: never call this while the same process holds it.
    """
    check_driver()
    dbt = Path(sys.executable).parent / "dbt"
    with writer_lock(settings):
        return subprocess.run(
            [str(dbt), *args, "--profiles-dir", "."],
            cwd=DBT_PROJECT_DIR,
            env=dbt_env(settings),
            capture_output=True,
            text=True,
            check=False,
        )


def main(argv: Sequence[str]) -> int:
    result = run_dbt(argv, Settings.from_env())
    sys.stdout.write(result.stdout)
    sys.stderr.write(result.stderr)
    return result.returncode


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
