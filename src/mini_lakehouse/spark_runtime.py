"""Run a Spark job in the Compose service `spark`, as dbt_runtime runs dbt.

A job is a PySpark script in spark/jobs/, which the service mounts read-only. It runs under
spark-submit in a memory-limited container on the Compose network, where it reaches the catalog
as `lakekeeper`. Spark gets no storage key: it asks the catalog for vended, per-table
credentials, as DuckDB does. A job that writes holds the writer lock, and is refused when it
would write to a warehouse on the read-only list. Each job refuses to start without
SPARK_ENV_MARKER, which only this runner sets, so it cannot be started around the lock by accident.
A job prints its result once, as one line: RESULT_PREFIX and a JSON object. It prints it at the
end, or just before a final check that may fail the job, so a failed job's output still holds it.

    python -m mini_lakehouse.spark_runtime maintain [--apply] [--older-than ISO_TIME] [--keep N]
        [--orphans-older-than ISO_TIME] [--tables NS.TABLE[,NS.TABLE...]] [--allow-main]
    python -m mini_lakehouse.spark_runtime climate [--explain] [--allow-mass-delete]
"""

import argparse
import json
import os
import subprocess
import sys
from collections.abc import Collection, Mapping, Sequence
from contextlib import nullcontext
from datetime import UTC, datetime

from mini_lakehouse.lakehouse import writer_lock
from mini_lakehouse.settings import MAIN_WAREHOUSE, REPO_ROOT, ReadOnlyWarehouse, Settings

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


def _utc_iso(moment: datetime) -> str:
    """`moment` as an ISO time in UTC. A time without a zone is taken as UTC, not as the host's."""
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC).isoformat()


def maintain(
    settings: Settings,
    *,
    apply: bool = False,
    older_than: datetime | None = None,
    keep: int | None = None,
    orphans_older_than: datetime | None = None,
    allow_recent_orphans: bool = False,
    tables: Sequence[str] | None = None,
    allow_main: bool = False,
) -> dict:
    """Run spark/jobs/maintenance.py on `settings.warehouse` and return its result.

    Without `apply` it only reports what expiry would free and which orphan files a removal
    would take, and takes no lock. With `apply` it expires snapshots and removes orphan files,
    under the writer lock, and is refused on a read-only warehouse. The retention comes from the
    settings (expire_days, expire_keep, orphan_days); `older_than`, `keep` and
    `orphans_older_than` change it for this run only. `tables` (`namespace.name`) limits the run
    to those; none means every table. `allow_recent_orphans` lets an orphan cutoff newer than 24
    hours through: for the tests and the practice measurement only.

    With `apply` on the main warehouse, any of `older_than`, `keep`, `orphans_older_than` and
    `tables` is refused before anything starts, unless `allow_main`: the snapshots a one-off
    retention lets go there are gone for good. The retention settings alone need no flag.
    """
    overrides = [
        name
        for name, given in (
            ("older_than", older_than is not None),
            ("keep", keep is not None),
            ("orphans_older_than", orphans_older_than is not None),
            ("tables", bool(tables)),
        )
        if given
    ]
    if apply and overrides and settings.warehouse == MAIN_WAREHOUSE and not allow_main:
        raise ValueError(
            f"Refused: {MAIN_WAREHOUSE} is the main warehouse: the one-off options "
            f"{', '.join(overrides)} replace its retention settings for this run, and the "
            "snapshots that expire are gone for good. Pass allow_main=True (--allow-main) if you "
            "mean it. Nothing was started."
        )
    args = ["--expire-days", str(settings.expire_days), "--keep", str(settings.expire_keep)]
    args += ["--orphan-days", str(settings.orphan_days)]
    # A one-off value comes after the setting's: the job's argparse keeps the last one.
    if keep is not None:
        args += ["--keep", str(keep)]
    if older_than is not None:
        args += ["--older-than", _utc_iso(older_than)]
    if orphans_older_than is not None:
        args += ["--orphans-older-than", _utc_iso(orphans_older_than)]
    if allow_recent_orphans:
        args.append("--allow-recent-orphans")
    if tables:
        args += ["--tables", ",".join(tables)]
    if apply:
        args.append("--apply")
    return run_spark(
        "maintenance.py", args, settings, catalogs={"lake": settings.warehouse}, writes=apply
    )


def climate(
    settings: Settings,
    *,
    source: str | None = None,
    target: str | None = None,
    namespace: str = "climate",
    normal_period: tuple[int, int] = (1991, 2020),
    months_only: bool = False,
    explain: bool = False,
    allow_mass_delete: bool = False,
) -> dict:
    """Run spark/jobs/climate.py and return its result: station_month and station_normal, from
    the RAW of `source` into the namespace `namespace` of `target`.

    `source` defaults to settings.climate_source (lakehouse_full) and is only read, with metrics
    reporting off; it may be on the read-only list. `target` defaults to
    settings.climate_warehouse (lakehouse_climate) and is written, so the job holds the writer
    lock and is refused when `target` is on the read-only list. `normal_period` is the first and
    last year of the normals; `months_only` leaves station_normal out. `explain` adds `plan` to
    the result: Spark's physical plan of station_month's query from RAW. The job refuses to
    delete more than settings.max_delete_share of a table's rows, as the sync does, unless
    `allow_mass_delete`.
    """
    first_year, last_year = normal_period
    args = ["--namespace", namespace]
    args += ["--normal-first", str(first_year), "--normal-last", str(last_year)]
    if months_only:
        args.append("--months-only")
    if explain:
        args.append("--explain")
    args += ["--max-delete-share", str(settings.max_delete_share)]
    if allow_mass_delete:
        args.append("--allow-mass-delete")
    return run_spark(
        "climate.py",
        args,
        settings,
        catalogs={
            "lake": target or settings.climate_warehouse,
            "source": source or settings.climate_source,
        },
        read_only=("source",),
        writes=True,
    )


def _count(number: int, noun: str) -> str:
    """`1 file`, `2 files`."""
    return f"{number} {noun}" + ("" if number == 1 else "s")


def _freed(files: int, size: int, orphans: int, *, applied: bool) -> str:
    """What expiry and the orphan removal freed, or would free in a dry run: the part that a
    table's line and the total share."""
    if applied:
        frees, removal = "expiry freed", "removed"
    else:
        frees, removal = "expiry would free", "to remove"
    return (
        f"{frees} {_count(files, 'file')}, {size:,} bytes; "
        f"{_count(orphans, 'orphan file')} {removal}"
    )


def maintenance_line(table: dict, *, applied: bool) -> str:
    """One table's line of a maintenance result, as `make maintain` prints it."""
    if applied:
        snapshots = f"{table['snapshots_before']} -> {table['snapshots_after']} snapshots"
    else:
        snapshots = _count(table["snapshots_before"], "snapshot")
    freed = _freed(
        table["predicted_files"], table["predicted_bytes"], len(table["orphans"]), applied=applied
    )
    return f"{table['table']}: {snapshots}; {freed}"


def print_maintenance(result: dict) -> None:
    """One line per table of a maintenance result, then the total."""
    applied = result["applied"]
    for table in result["tables"]:
        print(maintenance_line(table, applied=applied))
    freed = _freed(
        sum(table["predicted_files"] for table in result["tables"]),
        sum(table["predicted_bytes"] for table in result["tables"]),
        sum(len(table["orphans"]) for table in result["tables"]),
        applied=applied,
    )
    note = "" if applied else " A dry run: nothing was changed (--apply deletes them)."
    print(f"Total, {_count(len(result['tables']), 'table')}: {freed}.{note}")


def climate_line(name: str, table: dict) -> str:
    """One table's line of a climate result, as `make climate` prints it."""
    if table["snapshot_id"] is None:
        written = "nothing to write"
    else:
        how = "created" if table["created"] else "merged"
        written = f"{how} in snapshot {table['snapshot_id']}"
    return (
        f"{name}: {table['rows']:,} rows; {table['inserted']:,} inserted, "
        f"{table['updated']:,} updated, {table['deleted']:,} deleted; {written}"
    )


def print_climate(result: dict) -> None:
    """The source's row count, then one line per table of a climate result, then the plan if
    the result has one."""
    print(
        f"Source: {result['source_rows']:,} rows in raw.ghcn_daily "
        "(its current snapshot's total-records)"
    )
    for name, table in result["tables"].items():
        print(climate_line(name, table))
    if "plan" in result:
        print("The plan of station_month's query, from RAW:")
        print(result["plan"])


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m mini_lakehouse.spark_runtime",
        description="Run a Spark job in the Compose service spark.",
    )
    jobs = parser.add_subparsers(dest="job", required=True)
    climate_job = jobs.add_parser(
        "climate",
        description=(
            "Build station_month and station_normal (1991 to 2020) in the namespace climate of "
            "LAKEHOUSE_CLIMATE_WAREHOUSE (default lakehouse_climate), from the RAW of "
            "LAKEHOUSE_CLIMATE_SOURCE (default lakehouse_full), which is only read. Writes only "
            "what changed, under the writer lock."
        ),
    )
    climate_job.add_argument(
        "--explain",
        action="store_true",
        help="also print Spark's physical plan of station_month's query from RAW",
    )
    climate_job.add_argument(
        "--allow-mass-delete",
        action="store_true",
        help="let a run delete more than LAKEHOUSE_MAX_DELETE_SHARE of a table's rows",
    )
    maintenance = jobs.add_parser(
        "maintain",
        description=(
            "On LAKEHOUSE_WAREHOUSE (default lakehouse): report what snapshot expiry would free "
            "and which orphan files there are; with --apply, expire the snapshots and remove the "
            "orphan files. The retention comes from LAKEHOUSE_EXPIRE_DAYS, LAKEHOUSE_EXPIRE_KEEP "
            "and LAKEHOUSE_ORPHAN_DAYS. A time without a zone is UTC."
        ),
    )
    maintenance.add_argument(
        "--apply", action="store_true", help="expire and remove (default: report only)"
    )
    maintenance.add_argument(
        "--older-than",
        type=datetime.fromisoformat,
        metavar="ISO_TIME",
        help="expire snapshots committed before this time, for this run",
    )
    maintenance.add_argument(
        "--keep", type=int, metavar="N", help="never expire the newest N snapshots, for this run"
    )
    maintenance.add_argument(
        "--orphans-older-than",
        type=datetime.fromisoformat,
        metavar="ISO_TIME",
        help="remove orphan files written before this time, at least 24 hours ago, for this run",
    )
    maintenance.add_argument(
        "--tables", metavar="NS.TABLE[,NS.TABLE...]", help="only these tables (default: every one)"
    )
    maintenance.add_argument(
        "--allow-main",
        action="store_true",
        help=(
            f"allow --apply with any of the four options above on {MAIN_WAREHOUSE}, the main "
            "warehouse (refused by default)"
        ),
    )
    args = parser.parse_args(argv)
    if args.job == "climate":
        print_climate(
            climate(
                Settings.from_env(),
                explain=args.explain,
                allow_mass_delete=args.allow_mass_delete,
            )
        )
        return 0
    result = maintain(
        Settings.from_env(),
        apply=args.apply,
        older_than=args.older_than,
        keep=args.keep,
        orphans_older_than=args.orphans_older_than,
        tables=args.tables.split(",") if args.tables else None,
        allow_main=args.allow_main,
    )
    print_maintenance(result)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
