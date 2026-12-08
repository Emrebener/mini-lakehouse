"""The climate job's two tables computed by DuckDB, one year per statement, for the comparison in
docs/measurements.md ("The same job in DuckDB"). A month never crosses a year, so each year's station-months can be built
alone.

Reads lakehouse_full (read only) and writes Parquet files under .tmp/spark-measure/.

    env LAKEHOUSE_WAREHOUSE=lakehouse_full uv run python scripts/measurements/duckdb_climate_by_year.py
"""

import time

from mini_lakehouse.lakehouse import connect
from mini_lakehouse.settings import REPO_ROOT, Settings

OUT = REPO_ROOT / ".tmp" / "spark-measure" / "duck_station_month"
OUT.mkdir(parents=True, exist_ok=True)
NORMAL = OUT.parent / "duck_station_normal.parquet"
settings = Settings.from_env()
assert settings.warehouse == "lakehouse_full", settings.warehouse
con = connect(settings)

YEAR = """
COPY (
    WITH valid AS (
        SELECT station_id, obs_date, element, data_value
        FROM lake.raw.ghcn_daily
        WHERE obs_date BETWEEN DATE '{year}-01-01' AND DATE '{year}-12-31'
          AND _deleted_at IS NULL AND q_flag IS NULL
          AND element IN ('TMAX', 'TMIN', 'PRCP', 'SNOW', 'SNWD')
    ),
    days AS (
        SELECT
            station_id,
            obs_date,
            CAST(max(data_value) FILTER (WHERE element = 'TMAX') / 10.0 AS DECIMAL(18, 1)) AS tmax_c,
            CAST(max(data_value) FILTER (WHERE element = 'TMIN') / 10.0 AS DECIMAL(18, 1)) AS tmin_c,
            CAST(max(data_value) FILTER (WHERE element = 'PRCP') / 10.0 AS DECIMAL(18, 1)) AS prcp_mm,
            CAST(max(data_value) FILTER (WHERE element = 'SNOW') AS INTEGER) AS snow_mm
        FROM valid
        GROUP BY station_id, obs_date
    )
    SELECT
        station_id,
        CAST(date_trunc('month', obs_date) AS DATE) AS month_start,
        CAST(avg(tmax_c) AS DOUBLE) AS avg_tmax_c,
        CAST(avg(tmin_c) AS DOUBLE) AS avg_tmin_c,
        CAST(sum(prcp_mm) AS DOUBLE) AS total_prcp_mm,
        CAST(sum(snow_mm) AS INTEGER) AS total_snow_mm,
        CAST(count(tmax_c) AS INTEGER) AS days_with_tmax,
        CAST(count(tmin_c) AS INTEGER) AS days_with_tmin,
        CAST(count(prcp_mm) AS INTEGER) AS days_with_prcp,
        CAST(count(snow_mm) AS INTEGER) AS days_with_snow
    FROM days
    GROUP BY station_id, month_start
) TO '{path}' (FORMAT parquet)
"""

start = time.monotonic()
slowest = (0.0, None)
for year in range(1750, 2027):
    t = time.monotonic()
    path = OUT / f"{year}.parquet"
    con.execute(YEAR.format(year=year, path=path))
    took = time.monotonic() - t
    slowest = max(slowest, (took, year))
    if year % 25 == 0:
        print(f"through {year}: {time.monotonic() - start:.0f} s", flush=True)
months = con.execute(f"SELECT count(*) FROM read_parquet('{OUT}/*.parquet')").fetchone()[0]
print(
    f"station_month: {months:,} rows in {time.monotonic() - start:.0f} s; "
    f"slowest year {slowest[1]} took {slowest[0]:.1f} s",
    flush=True,
)

t = time.monotonic()
con.execute(f"""
COPY (
    SELECT
        station_id,
        month(month_start) AS month,
        avg(avg_tmax_c) AS normal_tmax_c,
        avg(avg_tmin_c) AS normal_tmin_c,
        avg(total_prcp_mm) AS normal_prcp_mm,
        CAST(count(avg_tmax_c) AS INTEGER) AS years_with_tmax,
        CAST(count(avg_tmin_c) AS INTEGER) AS years_with_tmin,
        CAST(count(total_prcp_mm) AS INTEGER) AS years_with_prcp
    FROM read_parquet('{OUT}/*.parquet')
    WHERE year(month_start) BETWEEN 1991 AND 2020
    GROUP BY station_id, month(month_start)
) TO '{NORMAL}' (FORMAT parquet)
""")
normals = con.execute(f"SELECT count(*) FROM read_parquet('{NORMAL}')").fetchone()[0]
print(f"station_normal: {normals:,} rows in {time.monotonic() - t:.0f} s", flush=True)
print(f"total {time.monotonic() - start:.0f} s", flush=True)
