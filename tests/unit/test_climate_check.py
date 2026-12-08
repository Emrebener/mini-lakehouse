import dataclasses
from datetime import date

import duckdb
import pytest

from mini_lakehouse import climate_check
from mini_lakehouse.climate_check import differing_station_months
from mini_lakehouse.settings import Settings

A, B = "ACW00011604", "AE000041196"
COLUMNS = (
    "station_id VARCHAR, month_start DATE, avg_tmax_c DOUBLE, avg_tmin_c DOUBLE, "
    "total_prcp_mm DOUBLE, total_snow_mm INTEGER, days_with_tmax INTEGER, "
    "days_with_tmin INTEGER, days_with_prcp INTEGER, days_with_snow INTEGER"
)
JAN = date(2024, 1, 1)
# One station-month: A's January 2024 in the fixture.
ROW = (A, JAN, 29.0, 23.3, 1.2, None, 2, 1, 1, 0)


@pytest.fixture
def tables():
    """An in-memory DuckDB with `spark` (station_month's columns) and `dbt` (the same and
    `_is_deleted`), each holding ROW. A test changes one of them."""
    con = duckdb.connect()
    con.execute(f"CREATE TABLE spark ({COLUMNS})")
    con.execute(f"CREATE TABLE dbt ({COLUMNS}, _is_deleted BOOLEAN)")
    con.execute("INSERT INTO spark VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", ROW)
    con.execute("INSERT INTO dbt VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, false)", ROW)
    yield con
    con.close()


def differing(con) -> int:
    return differing_station_months(con, "spark", "dbt")


def test_equal_tables_do_not_differ(tables):
    assert differing(tables) == 0


def test_the_doubles_may_differ_by_a_billionth_of_their_size(tables):
    # Neither engine promises the same last digit of an average, though none was seen to differ
    # (Spark spec, sections 9.4 and 19).
    tables.execute("UPDATE spark SET avg_tmax_c = 29.0 * (1 + 1e-12), total_prcp_mm = 1.2 + 1e-15")
    assert differing(tables) == 0
    tables.execute("UPDATE spark SET avg_tmin_c = 23.3 * (1 + 1e-8)")
    assert differing(tables) == 1


def test_the_tolerance_is_relative_not_absolute(tables):
    # 1e-12 apart is far below 1e-9 in absolute terms, but a millionth of 1e-6.
    tables.execute("UPDATE dbt SET total_prcp_mm = 1e-6")
    tables.execute("UPDATE spark SET total_prcp_mm = 1e-6 + 1e-12")
    assert differing(tables) == 1


@pytest.mark.parametrize(
    "change",
    [
        "total_snow_mm = 0",  # NULL against 0
        "avg_tmin_c = NULL",  # a value against NULL
        "days_with_tmax = 3",
        "days_with_snow = 1",
    ],
)
def test_counts_and_the_snow_total_are_compared_exactly_and_null_only_equals_null(tables, change):
    tables.execute(f"UPDATE spark SET {change}")
    assert differing(tables) == 1


def test_a_station_month_in_one_table_only_differs(tables):
    tables.execute("INSERT INTO spark VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (B, *ROW[1:]))
    tables.execute(
        "INSERT INTO dbt VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, false)",
        (A, date(2025, 1, 1), *ROW[2:]),
    )
    assert differing(tables) == 2


def test_a_tombstone_counts_as_gone(tables):
    # dbt marks a gone station-month _is_deleted and its post-hook removes it (docs/dbt.md).
    tables.execute("UPDATE dbt SET _is_deleted = true")
    assert differing(tables) == 1


class FakeConnection:
    """Stands in for a DuckDB connection: records each statement and answers every fetchone
    with `answer`."""

    def __init__(self, answer):
        self.statements = []
        self.answer = answer
        self.closed = False

    def execute(self, sql):
        self.statements.append(" ".join(sql.split()))
        return self

    def fetchone(self):
        return self.answer

    def close(self):
        self.closed = True


@pytest.mark.parametrize(("differ", "status"), [(0, 0), (2, 1)])
def test_main_compares_its_own_namespace_with_dbt_s_month_fact(monkeypatch, capsys, differ, status):
    settings = dataclasses.replace(Settings.from_env(), warehouse="w1", climate_warehouse="w2")
    monkeypatch.setattr(climate_check.Settings, "from_env", lambda: settings)
    runs = []
    monkeypatch.setattr(climate_check, "climate", lambda s, **kw: runs.append((s, kw)))
    con = FakeConnection(answer=(5, differ))
    monkeypatch.setattr(climate_check, "connect", lambda s: con)

    assert climate_check.main([]) == status

    # The monthly half of the job, over the RAW of the warehouse whose month fact it is compared with.
    assert runs == [
        (
            settings,
            {
                "source": "w1",
                "namespace": "climate_check",
                "months_only": True,
                "allow_mass_delete": False,
            },
        )
    ]
    attach, compare = con.statements
    assert attach == (
        f"ATTACH 'w2' AS climate (TYPE iceberg, URI '{settings.catalog_uri}', "
        "AUTHORIZATION_TYPE 'none')"
    )
    assert "FROM climate.climate_check.station_month AS s" in compare
    assert "lake.marts.fct_station_month" in compare
    assert con.closed
    assert capsys.readouterr().out == f"5 station-months compared, {differ} differ\n"


def test_main_passes_the_override_of_the_delete_guard(monkeypatch, capsys):
    settings = dataclasses.replace(Settings.from_env(), warehouse="w1", climate_warehouse="w2")
    monkeypatch.setattr(climate_check.Settings, "from_env", lambda: settings)
    runs = []
    monkeypatch.setattr(climate_check, "climate", lambda s, **kw: runs.append(kw))
    monkeypatch.setattr(climate_check, "connect", lambda s: FakeConnection(answer=(5, 0)))
    assert climate_check.main(["--allow-mass-delete"]) == 0
    assert runs[0]["allow_mass_delete"] is True
