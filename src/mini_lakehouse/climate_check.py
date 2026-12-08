"""The cross-check of the climate job against dbt (Spark spec, section 9.4): does Spark's
station_month hold the same station-months as dbt's fct_station_month?

    python -m mini_lakehouse.climate_check        (make climate-check)

It runs the job's monthly half over the RAW of LAKEHOUSE_WAREHOUSE (default lakehouse), which it
only reads, into the namespace climate_check of LAKEHOUSE_CLIMATE_WAREHOUSE (default
lakehouse_climate). Then DuckDB compares that table with the same warehouse's
marts.fct_station_month. Both are built from the same RAW, so they must agree. It prints how many
station-months it compared and how many differ, and exits 1 if any differ.
"""

import argparse
import sys
from collections.abc import Sequence

import duckdb

from mini_lakehouse.lakehouse import CATALOG, attach, connect
from mini_lakehouse.settings import Settings
from mini_lakehouse.spark_runtime import climate

NAMESPACE = "climate_check"
# The name the climate warehouse is attached under, next to `lake`.
CLIMATE_CATALOG = "climate"
# Compared exactly: the four day counts and the snow total, integers in both tables.
EXACT = ("total_snow_mm", "days_with_tmax", "days_with_tmin", "days_with_prcp", "days_with_snow")
# Compared within a relative tolerance: the doubles. They have not been seen to differ: over the
# full history Spark's averages equalled DuckDB's bit for bit (docs/measurements.md, "Spark's
# tables against DuckDB's"). Neither engine promises that, so the tolerance stays (Spark spec,
# sections 9.4 and 19).
CLOSE = ("avg_tmax_c", "avg_tmin_c", "total_prcp_mm")


def same_within(column: str, rel_tol: float) -> str:
    """SQL that is true when s.<column> and d.<column> are both NULL, or both set and apart by at
    most `rel_tol` of the larger one's size; never NULL."""
    s, d = f"s.{column}", f"d.{column}"
    return (
        f"CASE WHEN {s} IS NULL OR {d} IS NULL THEN {s} IS NULL AND {d} IS NULL "
        f"ELSE abs({s} - {d}) <= {rel_tol!r} * greatest(abs({s}), abs({d})) END"
    )


def compare_station_months(
    con: duckdb.DuckDBPyConnection, spark_table: str, dbt_table: str, rel_tol: float = 1e-9
) -> tuple[int, int]:
    """How many station-months the two tables hold between them, and how many of those differ.

    A station-month differs when only one table has it, when a count or the snow total differs
    (NULL equals NULL), or when an average or the precipitation total differs by more than
    `rel_tol` relative. dbt's table is read without its tombstones: a row with `_is_deleted` is
    gone (docs/dbt.md).
    """
    differs = " OR ".join(
        ["s.station_id IS NULL", "d.station_id IS NULL"]
        + [f"s.{column} IS DISTINCT FROM d.{column}" for column in EXACT]
        + [f"NOT ({same_within(column, rel_tol)})" for column in CLOSE]
    )
    return con.execute(f"""
        SELECT count(*), count(*) FILTER (WHERE {differs})
        FROM {spark_table} AS s
        FULL JOIN (SELECT * FROM {dbt_table} WHERE NOT _is_deleted) AS d
            ON s.station_id = d.station_id AND s.month_start = d.month_start
    """).fetchone()


def differing_station_months(
    con: duckdb.DuckDBPyConnection, spark_table: str, dbt_table: str, rel_tol: float = 1e-9
) -> int:
    """The station-months that differ between the two tables (compare_station_months)."""
    return compare_station_months(con, spark_table, dbt_table, rel_tol)[1]


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m mini_lakehouse.climate_check",
        description=(
            "Build station_month from LAKEHOUSE_WAREHOUSE's RAW (read only) into the namespace "
            f"{NAMESPACE} of LAKEHOUSE_CLIMATE_WAREHOUSE, compare it with LAKEHOUSE_WAREHOUSE's "
            "marts.fct_station_month, and exit 1 if any station-month differs."
        ),
    )
    parser.add_argument(
        "--allow-mass-delete",
        action="store_true",
        help="let the run delete more than LAKEHOUSE_MAX_DELETE_SHARE of station_month's rows",
    )
    args = parser.parse_args(argv)
    settings = Settings.from_env()
    climate(
        settings,
        source=settings.warehouse,
        namespace=NAMESPACE,
        months_only=True,
        allow_mass_delete=args.allow_mass_delete,
    )
    con = connect(settings)
    try:
        attach(con, settings.climate_warehouse, CLIMATE_CATALOG, settings)
        compared, differing = compare_station_months(
            con,
            f"{CLIMATE_CATALOG}.{NAMESPACE}.station_month",
            f"{CATALOG}.marts.fct_station_month",
        )
    finally:
        con.close()
    print(f"{compared:,} station-months compared, {differing:,} differ")
    return 1 if differing else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
