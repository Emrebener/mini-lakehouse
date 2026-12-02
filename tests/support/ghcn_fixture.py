"""Builds a NOAA-layout GHCN source in a temp folder, for tests that must not touch the network."""

import shutil
from pathlib import Path

import duckdb

from mini_lakehouse.source import GhcnSource

FIXTURES = Path(__file__).resolve().parent.parent / "fixtures" / "ghcn"

# (station_id, yyyymmdd, element, value, q_flag)
Obs = tuple[str, str, str, int, str | None]

A, B = "ACW00011604", "AE000041196"
BASE: dict[int, list[Obs]] = {
    2024: [
        (A, "20240101", "TMAX", 289, None),
        (A, "20240101", "TMIN", 233, None),
        (A, "20240101", "PRCP", 12, None),
        (A, "20240102", "TMAX", 291, None),
        (B, "20240101", "TMAX", 250, None),
        (B, "20240101", "TMIN", 999, "G"),
    ],
    2025: [
        (A, "20250101", "TMAX", 300, None),
        (B, "20250101", "PRCP", 0, None),
        (B, "20250101", "SNOW", 5, None),
        (B, "20250102", "TAVG", 200, None),
    ],
}
# 2025 republished: A's TMAX corrected, B's PRCP and SNOW withdrawn, one new row for A.
CHANGED_2025: list[Obs] = [
    (A, "20250101", "TMAX", 305, None),
    (B, "20250102", "TAVG", 200, None),
    (A, "20250103", "TMIN", 210, None),
]

REFERENCE_FILES = ("ghcnd-stations.txt", "ghcnd-countries.txt", "ghcnd-states.txt")


def write_year(root: Path, year: int, rows: list[Obs]) -> None:
    """Write one year as NOAA does: YEAR=<y>/ELEMENT=<e>/*.parquet, with only the seven in-file
    columns (ELEMENT and YEAR exist only in the path). Replaces the year's folder."""
    year_dir = root / "parquet" / "by_year" / f"YEAR={year}"
    shutil.rmtree(year_dir, ignore_errors=True)
    con = duckdb.connect()
    for element in sorted({r[2] for r in rows}):
        out = year_dir / f"ELEMENT={element}"
        out.mkdir(parents=True)
        data = [(r[0], r[1], r[3], None, r[4], None, None) for r in rows if r[2] == element]
        con.execute(
            "CREATE OR REPLACE TABLE t (ID VARCHAR, DATE VARCHAR, DATA_VALUE BIGINT, "
            "M_FLAG VARCHAR, Q_FLAG VARCHAR, S_FLAG VARCHAR, OBS_TIME VARCHAR)"
        )
        con.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?, ?, ?)", data)
        con.execute(f"COPY t TO '{out / 'part_0.snappy.parquet'}' (FORMAT parquet)")
    con.close()


def write_reference(root: Path) -> None:
    root.mkdir(parents=True, exist_ok=True)
    for name in REFERENCE_FILES:
        shutil.copyfile(FIXTURES / name, root / name)


def make_source(root: Path) -> GhcnSource:
    for year, rows in BASE.items():
        write_year(root, year, rows)
    write_reference(root)
    return GhcnSource(str(root))


# A year apart from the others, so the published years have a gap (as NOAA's 1751 to 1762 do).
GAP_YEAR = 2020
GAP_YEAR_ROWS: list[Obs] = [(A, "20200101", "TMAX", 100, None), (B, "20200102", "PRCP", 3, None)]


def make_source_with_gap(root: Path) -> GhcnSource:
    """make_source plus GAP_YEAR: published years 2020, 2024 and 2025."""
    src = make_source(root)
    write_year(root, GAP_YEAR, GAP_YEAR_ROWS)
    return src
