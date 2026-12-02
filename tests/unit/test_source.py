from datetime import date

import duckdb

from mini_lakehouse.source import (
    ELEMENTS_CSV,
    STATIONS_FILE,
    GhcnSource,
    elements_files_sql,
    elements_sql,
)
from tests.support.ghcn_fixture import make_source, make_source_with_gap


def test_year_glob_and_scope():
    src = GhcnSource("s3://noaa-ghcn-pds")
    assert src.year_glob(2025) == "s3://noaa-ghcn-pds/parquet/by_year/YEAR=2025/*/*.parquet"
    assert src.year_scope(2025) == "obs_date BETWEEN DATE '2025-01-01' AND DATE '2025-12-31'"


def test_observations(tmp_path):
    src = make_source(tmp_path)
    rows = duckdb.sql(
        src.observations_sql(2024) + " ORDER BY station_id, obs_date, element"
    ).fetchall()
    assert len(rows) == 6
    assert rows[0] == ("ACW00011604", date(2024, 1, 1), "PRCP", 12, None, None, None, None)
    assert [r[5] for r in rows if r[0] == "AE000041196" and r[2] == "TMIN"] == ["G"]


def test_fixture_files_have_noaas_in_file_columns(tmp_path):
    make_source(tmp_path)
    files = list((tmp_path / "parquet/by_year/YEAR=2024").glob("ELEMENT=*/*.parquet"))
    assert files
    schema = duckdb.sql(
        f"DESCRIBE SELECT * FROM read_parquet('{files[0]}', hive_partitioning = false)"
    ).fetchall()
    assert [(r[0], r[1]) for r in schema] == [
        ("ID", "VARCHAR"),
        ("DATE", "VARCHAR"),
        ("DATA_VALUE", "BIGINT"),
        ("M_FLAG", "VARCHAR"),
        ("Q_FLAG", "VARCHAR"),
        ("S_FLAG", "VARCHAR"),
        ("OBS_TIME", "VARCHAR"),
    ]


def test_stations(tmp_path):
    src = make_source(tmp_path)
    rows = {r[0]: r for r in duckdb.sql(src.stations_sql()).fetchall()}
    assert rows["ACW00011604"] == (
        "ACW00011604",
        17.1167,
        -61.7833,
        10.1,
        None,
        "ST JOHNS COOLIDGE FLD",
        None,
        None,
        None,
    )
    assert rows["AE000041196"][5:] == ("SHARJAH INTER. AIRP", "GSN", None, "41196")
    assert rows["USW00094728"][4] == "NY"


def test_countries_and_states(tmp_path):
    src = make_source(tmp_path)
    assert ("AE", "United Arab Emirates") in duckdb.sql(src.countries_sql()).fetchall()
    assert ("NY", "NEW YORK") in duckdb.sql(src.states_sql()).fetchall()


def test_file_count_and_size(tmp_path):
    src = make_source(tmp_path)
    year_files = list((tmp_path / "parquet/by_year/YEAR=2024").glob("ELEMENT=*/*.parquet"))
    size = sum(f.stat().st_size for f in year_files)
    assert duckdb.sql(src.year_files_sql(2024)).fetchall() == [(3, size)]
    assert duckdb.sql(src.year_files_sql(1999)).fetchall() == [(0, 0)]  # no files: no error
    stations = (tmp_path / STATIONS_FILE).stat().st_size
    assert duckdb.sql(src.reference_files_sql(STATIONS_FILE)).fetchall() == [(1, stations)]
    assert duckdb.sql(elements_files_sql()).fetchall() == [(1, ELEMENTS_CSV.stat().st_size)]


def test_elements_sql():
    result = duckdb.sql(elements_sql())
    assert result.columns == ["element", "description", "unit", "scale"]
    rows = result.fetchall()
    assert len(rows) == 10
    assert next(r for r in rows if r[0] == "TMAX") == ("TMAX", "Maximum temperature", "degC", 0.1)


def test_published_years_come_from_one_listing_of_the_source(tmp_path):
    src = make_source_with_gap(tmp_path)
    (tmp_path / "parquet/by_year/YEAR=2019").mkdir()  # a folder without files is not a year
    assert duckdb.sql(src.published_years_sql()).fetchall() == [(2020,), (2024,), (2025,)]
