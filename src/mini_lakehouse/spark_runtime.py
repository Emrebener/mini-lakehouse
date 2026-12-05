"""Run a Spark job in the Compose service `spark`, as dbt_runtime runs dbt.

A job is a PySpark script in spark/jobs/, which the service mounts read-only. It runs under
spark-submit in a memory-limited container on the Compose network, where it reaches the catalog
as `lakekeeper`. Spark gets no storage key: it asks the catalog for vended, per-table
credentials, as DuckDB does. A job that writes holds the writer lock, and is refused when it
would write to a warehouse on the read-only list. Each job refuses to start without
SPARK_ENV_MARKER, which only this runner sets, so it cannot be started around the lock by accident.
A job prints its result last, as one line: RESULT_PREFIX and a JSON object.
"""

import json
import os
import subprocess
from collections.abc import Collection, Mapping, Sequence
from contextlib import nullcontext

from mini_lakehouse.lakehouse import writer_lock
from mini_lakehouse.settings import REPO_ROOT, Settings

SPARK_ENV_MARKER = "LAKEHOUSE_SPARK_RUNTIME"
# The catalog as the container sees it, on the Compose network.
COMPOSE_CATALOG_URI = "http://lakekeeper:8181/catalog"
# Where the service mounts spark/jobs/.
JOBS_DIR = "/opt/mini-lakehouse/spark/jobs"
RESULT_PREFIX = "RESULT "
SPARK_IMAGE = "mini-lakehouse-spark"
SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
# How many of the last lines of each output stream a failed job's exception carries.
TAIL_LINES = 40


class ReadOnlyWarehouse(RuntimeError):
    """A job that writes was pointed at a warehouse on the read-only list."""


class SparkUnavailable(RuntimeError):
    """Docker or the Spark image is missing. Nothing was started."""


class SparkJobFailed(RuntimeError):
    """The job exited non-zero or printed no result.

    The message ends with the last lines of the job's output (output_tail), so a caller can
    match the job's own error text.
    """

    def __init__(self, message: str, returncode: int = 0, output_tail: str = "") -> None:
        super().__init__(f"{message}\n{output_tail}" if output_tail else message)
        self.returncode = returncode
        self.output_tail = output_tail


def output_tail(stdout: str, stderr: str) -> str:
    """The last lines of stderr, then the last lines of stdout, for a failed job's exception.

    spark-submit prints everything the Python job writes, its traceback and exit message
    included, on its own stdout. Spark's log and Docker's messages go to stderr. So the job's
    own lines come last.
    """
    return "\n".join([*stderr.splitlines()[-TAIL_LINES:], *stdout.splitlines()[-TAIL_LINES:]])


def catalog_conf(name: str, warehouse: str, *, read_only: bool = False) -> dict[str, str]:
    """Spark's settings for the Iceberg REST catalog `name` on `warehouse`: those the spike ran.

    No storage setting: the access-delegation header makes the catalog vend credentials. A
    read-only catalog also sends no scan metrics to the catalog, as the spike's reads of
    lakehouse_full did not.
    """
    prefix = f"spark.sql.catalog.{name}"
    conf = {
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.catalog-impl": "org.apache.iceberg.rest.RESTCatalog",
        f"{prefix}.uri": COMPOSE_CATALOG_URI,
        f"{prefix}.warehouse": warehouse,
        f"{prefix}.header.X-Iceberg-Access-Delegation": "vended-credentials",
    }
    if read_only:
        conf[f"{prefix}.rest-metrics-reporting-enabled"] = "false"
    return conf


def spark_command(
    script: str,
    args: Sequence[str],
    settings: Settings,
    catalogs: Mapping[str, str],
    read_only: Collection[str] = (),
) -> list[str]:
    """The command that runs `script` with `args` under spark-submit in the service `spark`.

    `catalogs` maps each catalog name the job uses to its warehouse; those named in `read_only`
    get the read-only settings. Timestamps are read and written in UTC, as dbt's are.
    """
    conf = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.session.timeZone": "UTC",
    }
    for name, warehouse in catalogs.items():
        conf |= catalog_conf(name, warehouse, read_only=name in read_only)
    command = ["docker", "compose", "--profile", "spark", "run", "--rm", "-T"]
    command += ["-e", f"{SPARK_ENV_MARKER}=1", "spark", SPARK_SUBMIT]
    command += ["--master", f"local[{settings.spark_cores}]"]
    command += ["--driver-memory", settings.spark_heap]
    for key, value in conf.items():
        command += ["--conf", f"{key}={value}"]
    return [*command, f"{JOBS_DIR}/{script}", *args]


def parse_result(stdout: str) -> dict:
    """The JSON of the last line that starts with RESULT_PREFIX; SparkJobFailed if there is none."""
    for line in reversed(stdout.splitlines()):
        if line.startswith(RESULT_PREFIX):
            try:
                return json.loads(line.removeprefix(RESULT_PREFIX))
            except json.JSONDecodeError as err:
                raise SparkJobFailed(f"The job's result line is not JSON: {line!r}") from err
    raise SparkJobFailed(f"The job printed no line starting with {RESULT_PREFIX!r}.")


def check_image() -> None:
    """Raise SparkUnavailable unless Docker answers and holds the Spark image."""
    try:
        found = subprocess.run(
            ["docker", "image", "inspect", SPARK_IMAGE],
            capture_output=True,
            text=True,
            check=False,
        )
    except FileNotFoundError as err:
        raise SparkUnavailable(
            "No `docker` command. Install Docker, then build the image with `make spark-image`."
        ) from err
    if found.returncode != 0:
        detail = found.stderr.strip() or f"`docker image inspect` exited {found.returncode}"
        raise SparkUnavailable(
            f"Cannot use the image {SPARK_IMAGE} ({detail}). Build it with `make spark-image`, "
            "with Docker running."
        )


def run_spark(
    script: str,
    args: Sequence[str],
    settings: Settings,
    *,
    catalogs: Mapping[str, str],
    writes: bool,
    read_only: Collection[str] = (),
) -> dict:
    """Run a job in the Compose service and return its result.

    A job that writes is refused when any catalog not named in `read_only` is on a read-only
    warehouse, and runs under the writer lock. Docker and the image are checked before the lock
    is taken. The lock is not reentrant: never call this while the same process holds it.
    """
    if writes:
        refused = sorted(
            {
                warehouse
                for name, warehouse in catalogs.items()
                if name not in read_only and warehouse in settings.read_only_warehouses
            }
        )
        if refused:
            raise ReadOnlyWarehouse(
                f"Refused: {script} writes, and the read-only list "
                f"(LAKEHOUSE_READ_ONLY_WAREHOUSES) holds {', '.join(refused)}. Nothing was started."
            )
    check_image()
    with writer_lock(settings) if writes else nullcontext():
        completed = subprocess.run(
            spark_command(script, args, settings, catalogs, read_only),
            cwd=REPO_ROOT,
            # Compose reads the container's memory limit from this variable.
            env={**os.environ, "LAKEHOUSE_SPARK_MEMORY": settings.spark_memory},
            capture_output=True,
            text=True,
            check=False,
        )
    tail = output_tail(completed.stdout, completed.stderr)
    if completed.returncode == 137:
        raise SparkJobFailed(
            f"{script} was killed at the container's memory limit of {settings.spark_memory} "
            f"(exit 137). Raise LAKEHOUSE_SPARK_MEMORY, or lower LAKEHOUSE_SPARK_HEAP (now "
            f"{settings.spark_heap}) or LAKEHOUSE_SPARK_CORES (now {settings.spark_cores}).",
            completed.returncode,
            tail,
        )
    if completed.returncode != 0:
        raise SparkJobFailed(
            f"{script} failed with exit status {completed.returncode}.", completed.returncode, tail
        )
    try:
        return parse_result(completed.stdout)
    except SparkJobFailed as err:
        raise SparkJobFailed(str(err), completed.returncode, tail) from err
