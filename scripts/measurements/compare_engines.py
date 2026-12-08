"""Spark's two climate tables in lakehouse_climate against the Parquet files that
duckdb_climate_by_year.py wrote, for docs/measurements.md ("Spark's tables against DuckDB's").
Reads only.

    uv run python scripts/measurements/compare_engines.py
"""

import dataclasses
import time

from mini_lakehouse.climate_check import CLOSE, EXACT, same_within
from mini_lakehouse.lakehouse import connect
from mini_lakehouse.settings import REPO_ROOT, Settings

OUT = REPO_ROOT / ".tmp" / "spark-measure"
con = connect(dataclasses.replace(Settings.from_env(), warehouse="lakehouse_climate"))
t = time.monotonic()
outside = " OR ".join(
    ["s.station_id IS NULL", "d.station_id IS NULL"]
    + [f"s.{c} IS DISTINCT FROM d.{c}" for c in EXACT]
    + [f"NOT ({same_within(c, 1e-9)})" for c in CLOSE]
)
not_bit_equal = " OR ".join(f"s.{c} IS DISTINCT FROM d.{c}" for c in CLOSE)
print("EXACT columns:", EXACT, "| CLOSE columns:", CLOSE)
print(
    "station_month (compared, differing beyond 1e-9 or in a count, not bit-equal in a double):",
    con.execute(f"""
        SELECT count(*), count(*) FILTER (WHERE {outside}), count(*) FILTER (WHERE {not_bit_equal})
        FROM lake.climate.station_month AS s
        FULL JOIN read_parquet('{OUT}/duck_station_month/*.parquet') AS d
          ON s.station_id = d.station_id AND s.month_start = d.month_start""").fetchone(),
    f"{time.monotonic() - t:.0f} s",
)
print(
    "largest relative difference in avg_tmax_c:",
    con.execute(f"""
        SELECT max(abs(s.avg_tmax_c - d.avg_tmax_c) / greatest(abs(s.avg_tmax_c), abs(d.avg_tmax_c)))
        FROM lake.climate.station_month AS s
        JOIN read_parquet('{OUT}/duck_station_month/*.parquet') AS d
          ON s.station_id = d.station_id AND s.month_start = d.month_start
        WHERE s.avg_tmax_c <> d.avg_tmax_c""").fetchone()[0],
)
doubles = ("normal_tmax_c", "normal_tmin_c", "normal_prcp_mm")
counts = ("years_with_tmax", "years_with_tmin", "years_with_prcp")
n_out = " OR ".join(
    ["s.station_id IS NULL", "d.station_id IS NULL"]
    + [f"s.{c} IS DISTINCT FROM d.{c}" for c in counts]
    + [f"NOT ({same_within(c, 1e-9)})" for c in doubles]
)
print(
    "station_normal (compared, differing beyond 1e-9 or in a count):",
    con.execute(f"""
        SELECT count(*), count(*) FILTER (WHERE {n_out})
        FROM lake.climate.station_normal AS s
        FULL JOIN read_parquet('{OUT}/duck_station_normal.parquet') AS d
          ON s.station_id = d.station_id AND s.month = d.month""").fetchone(),
)
