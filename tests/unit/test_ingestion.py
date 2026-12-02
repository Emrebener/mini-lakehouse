"""The RAW checks: counted by query, per synced slice, and failing when any slice fails."""

import duckdb

from mini_lakehouse.defs.ingestion import SliceReport, check_results, count_live_rows
from mini_lakehouse.tables import TableSpec, ensure_table

SPEC = TableSpec(name="lake.raw.t", columns=(("k", "INTEGER"), ("v", "INTEGER")), key=("k",))


def test_live_rows_and_duplicate_keys_are_counted_in_the_scope():
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS lake")
    ensure_table(con, SPEC)
    con.execute(
        "INSERT INTO lake.raw.t (k, v, _deleted_at) VALUES "
        "(1, 1, NULL), (1, 2, NULL), (2, 1, now()), (3, 1, NULL), (9, 1, NULL)"
    )
    # In k <= 3: live rows 1, 1 and 3 (2 is marked deleted, 9 is outside); key 1 twice.
    assert count_live_rows(con, SPEC, "k <= 3") == (3, 1)
    assert count_live_rows(con, SPEC, None) == (4, 1)


def test_a_check_fails_when_any_year_fails():
    good = SliceReport(metadata={}, source_rows=4, live_rows=4, duplicate_keys=0)
    bad = SliceReport(metadata={}, source_rows=4, live_rows=3, duplicate_keys=2)
    results = check_results({"year 2024": good, "year 2025": bad})
    assert {r.check_name: r.passed for r in results} == {
        "live_rows_match_source": False,
        "no_duplicate_live_keys": False,
    }
    detail = {r.check_name: r.metadata["detail"].value for r in results}
    assert detail["live_rows_match_source"]["year 2025"] == {"live_rows": 3, "source_rows": 4}
    assert detail["no_duplicate_live_keys"] == {"year 2024": 0, "year 2025": 2}
    assert all(r.passed for r in check_results({"year 2024": good}))
