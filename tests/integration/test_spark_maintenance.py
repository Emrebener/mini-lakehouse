"""Spark's maintenance job on the fixture: the audit, expiry, orphan removal, and DuckDB and dbt
afterwards.

The module-scoped fixture `churned` prepares the warehouse once; the tests that change it run in
file order. Each `maintain` call is a Spark run of about 30 s.
"""

from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import duckdb
import pytest
from pytest import approx

from mini_lakehouse import catalog
from mini_lakehouse.lakehouse import connect, latest_snapshot_id
from mini_lakehouse.maintenance import compact
from mini_lakehouse.reclaim import purge_tables
from mini_lakehouse.spark_runtime import SparkJobFailed, maintain
from tests.support.ghcn_fixture import BASE, CHANGED_2025, make_source, write_year

from .conftest import build, load_raw, sync_year, table_files, vended_connection

pytestmark = [pytest.mark.integration, pytest.mark.spark]

ALL_TABLES = (
    "raw.ghcn_daily",
    "raw.ghcn_stations",
    "raw.ghcn_countries",
    "raw.ghcn_states",
    "raw.ghcn_elements",
    "staging.stg_ghcn__observations",
    "staging.stg_ghcn__stations",
    "staging.stg_ghcn__elements",
    "marts.dim_station",
    "marts.dim_element",
    "marts.fct_daily_weather",
    "marts.fct_station_month",
)
A, B = "ACW00011604", "AE000041196"


def NOW() -> datetime:
    """A cutoff just after now, in UTC: every snapshot and file written so far is older."""
    return datetime.now(UTC) + timedelta(seconds=5)


def by_table(result: dict) -> dict:
    return {entry["table"]: entry for entry in result["tables"]}


def snapshot_ids(con, table: str) -> list[int]:
    """The table's snapshot IDs, oldest first."""
    return [
        row[0]
        for row in con.execute(
            f"SELECT snapshot_id FROM iceberg_snapshots(lake.{table}) ORDER BY sequence_number"
        ).fetchall()
    ]


def metadata_location(settings, table: str) -> str:
    """The table's current metadata file, from the catalog. Only this field is read: the
    response also holds vended credentials."""
    namespace, name = table.split(".")
    return catalog.rest(settings, f"/namespaces/{namespace}/tables/{name}")["metadata-location"]


@pytest.fixture(scope="module")
def churned(test_settings, tmp_path_factory):
    """Fixture data after a changed year, a second dbt build and a DuckDB compaction of
    raw.ghcn_daily, plus two kinds of orphans: the files DuckDB's own expiry cut loose in
    stg_ghcn__observations, and a stray file written into fct_daily_weather's folder."""
    # The session's warehouse is the climate job's target too, which purge_tables refuses.
    purge_tables(test_settings, wait=False, allow_main=True)
    root = tmp_path_factory.mktemp("churned")
    src = make_source(root)
    con = connect(test_settings)
    load_raw(con, src)
    build(test_settings, "staging", "marts")
    write_year(root, 2025, CHANGED_2025)
    sync_year(con, src, 2025)
    build(test_settings, "staging", "marts")
    compact(con, "lake.raw.ghcn_daily", force=True)

    # DuckDB's expiry removes the snapshots from the metadata and deletes no file, so the files
    # that only those snapshots used become orphans. The extension reads the TIMESTAMP as UTC
    # (docs/measurements.md, "Snapshot expiry").
    staging = "lake.staging.stg_ghcn__observations"
    compact(con, staging, force=True)
    cutoff = NOW().strftime("%Y-%m-%d %H:%M:%S")
    con.execute(
        f"CALL iceberg_expire_snapshots('{staging}', older_than => TIMESTAMP '{cutoff}', "
        "retain_last => 1)"
    )
    assert len(snapshot_ids(con, "staging.stg_ghcn__observations")) == 1

    probe, location = vended_connection(con, "marts.fct_daily_weather")
    stray = f"{location}/data/stray.parquet"
    probe.execute(f"COPY (SELECT 1 AS x) TO '{stray}' (FORMAT parquet)")
    probe.close()

    prepared = SimpleNamespace(
        rows={
            t: con.execute(f"SELECT * FROM lake.{t} ORDER BY ALL").fetchall() for t in ALL_TABLES
        },
        snapshots={t: snapshot_ids(con, t) for t in ALL_TABLES},
        stray=stray,
        src=src,
        root=root,
    )
    con.close()
    return prepared


def test_a_dry_run_predicts_and_deletes_nothing(churned, test_settings, con):
    before = {t: table_files(con, t) for t in ALL_TABLES}
    result = maintain(test_settings, older_than=NOW(), keep=1)
    assert result["applied"] is False
    assert {t: table_files(con, t) for t in ALL_TABLES} == before
    raw = by_table(result)["raw.ghcn_daily"]
    assert raw["snapshots_before"] == 4 and raw["predicted_files"] > 0
    assert "snapshots_after" not in raw and "deleted_data_files" not in raw


def test_the_default_retention_expires_nothing_on_fresh_tables(churned, test_settings, con):
    heads = {t: metadata_location(test_settings, t) for t in ALL_TABLES}
    result = maintain(test_settings, apply=True)
    assert all(
        t["snapshots_after"] == t["snapshots_before"] and t["predicted_files"] == 0
        for t in result["tables"]
    )
    assert all(t["orphans"] == [] for t in result["tables"])  # every orphan is minutes old
    # No commit at all: not even a metadata file.
    assert {t: metadata_location(test_settings, t) for t in ALL_TABLES} == heads


def test_a_recent_orphan_cutoff_is_refused_without_the_flag(churned, test_settings):
    with pytest.raises(SparkJobFailed, match="24 hours"):
        maintain(test_settings, apply=True, orphans_older_than=NOW())


def test_an_unknown_table_fails_before_anything_expires(churned, test_settings, con):
    with pytest.raises(SparkJobFailed, match="raw.no_such_table.*raw.ghcn_daily"):
        maintain(
            test_settings,
            apply=True,
            older_than=NOW(),
            keep=1,
            tables=["raw.ghcn_daily", "raw.no_such_table"],
        )
    assert len(snapshot_ids(con, "raw.ghcn_daily")) == 4


def test_keep_holds_back_the_newest_snapshots(churned, test_settings, connect_fresh):
    # A cutoff of now lets every snapshot but the newest `keep` go. Iceberg's own default keeps
    # 1, so this fails unless keep 3 reaches the procedure: only the oldest of the 4 expires.
    table = "raw.ghcn_daily"
    result = maintain(test_settings, apply=True, older_than=NOW(), keep=3, tables=[table])
    [raw] = result["tables"]
    assert (raw["snapshots_before"], raw["snapshots_after"]) == (4, 3)
    assert snapshot_ids(connect_fresh(), table) == churned.snapshots[table][1:]
    assert raw["deleted_data_files"] + raw["deleted_delete_files"] == raw["predicted_files"]


def test_a_snapshot_committed_at_the_cutoff_stays(churned, test_settings, con, connect_fresh):
    # The test before left the last 3 of the 4 snapshots. keep 1 alone would leave one; the
    # cutoff at the third one's commit time leaves two. So the cutoff reaches Iceberg as the
    # audit reads it, to the millisecond.
    table = "raw.ghcn_daily"
    [(committed,)] = con.execute(
        f"SELECT timestamp_ms FROM iceberg_snapshots(lake.{table}) "
        f"WHERE snapshot_id = {churned.snapshots[table][2]}"
    ).fetchall()
    third = committed.replace(tzinfo=UTC)  # TIMESTAMP_MS has no zone; its value is UTC
    before = table_files(con, table)
    result = maintain(test_settings, apply=True, older_than=third, keep=1, tables=[table])
    [raw] = result["tables"]
    assert (raw["snapshots_before"], raw["snapshots_after"]) == (3, 2)
    assert snapshot_ids(connect_fresh(), table) == churned.snapshots[table][2:]
    gone = before - table_files(connect_fresh(), table)
    assert {f for f in gone if f.endswith(".parquet")} == set(raw["predicted_paths"])
    assert raw["deleted_data_files"] + raw["deleted_delete_files"] == raw["predicted_files"]


def test_maintenance_deletes_exactly_what_the_audit_predicted(churned, test_settings, con):
    before = {t: table_files(con, t) for t in ALL_TABLES}
    result = maintain(
        test_settings,
        apply=True,
        older_than=NOW(),
        keep=1,
        orphans_older_than=NOW(),
        allow_recent_orphans=True,
    )
    for t in result["tables"]:
        name = t["table"]
        gone = before[name] - table_files(con, name)
        assert set(t["orphans"]) <= gone, name  # each orphan reported left the store
        data_gone = {f for f in gone if f.endswith(".parquet")} - set(t["orphans"])
        assert data_gone == set(t["predicted_paths"]), name
        assert t["deleted_data_files"] + t["deleted_delete_files"] == t["predicted_files"], name
        assert t["snapshots_after"] == 1, name
    assert by_table(result)["marts.fct_daily_weather"]["orphans"] == [churned.stray]
    assert len(by_table(result)["staging.stg_ghcn__observations"]["orphans"]) > 0


def test_duckdb_reads_the_same_rows_and_only_kept_snapshots(churned, connect_fresh):
    c = connect_fresh()
    for t in ALL_TABLES:
        assert c.execute(f"SELECT * FROM lake.{t} ORDER BY ALL").fetchall() == churned.rows[t], t
    old, kept = churned.snapshots["raw.ghcn_daily"][0], churned.snapshots["raw.ghcn_daily"][-1]
    assert (
        c.execute(f"SELECT count(*) FROM lake.raw.ghcn_daily AT (VERSION => {kept})").fetchone()[0]
        == 11
    )
    with pytest.raises(duckdb.Error, match="Could not find snapshot"):
        c.execute(f"SELECT count(*) FROM lake.raw.ghcn_daily AT (VERSION => {old})").fetchall()


def test_an_unchanged_pipeline_run_still_writes_nothing(churned, test_settings, connect_fresh):
    c = connect_fresh()
    heads = {t: latest_snapshot_id(c, f"lake.{t}") for t in ALL_TABLES}
    load_raw(c, churned.src)  # 2024, 2025 and the four reference tables, unchanged
    build(test_settings, "staging", "marts")
    assert {t: latest_snapshot_id(connect_fresh(), f"lake.{t}") for t in ALL_TABLES} == heads


def test_a_real_change_still_builds_after_maintenance(churned, test_settings, connect_fresh):
    write_year(churned.root, 2025, BASE[2025])
    sync_year(connect_fresh(), churned.src, 2025)
    build(test_settings, "staging", "marts")  # asserts that dbt's tests pass
    c = connect_fresh()
    rows = c.execute(
        "SELECT station_id, obs_date, tmax_c, tmin_c, prcp_mm, snow_mm "
        "FROM lake.marts.fct_daily_weather WHERE year(obs_date) = 2025 ORDER BY 1, 2"
    ).fetchall()
    # What test_first_build expects for 2025.
    assert rows == [
        approx((A, date(2025, 1, 1), 30.0, None, None, None)),
        approx((B, date(2025, 1, 1), None, None, 0.0, 5)),
    ]
    for fact in ("marts.fct_daily_weather", "marts.fct_station_month"):
        assert c.execute(f"SELECT count(*) FROM lake.{fact} WHERE _is_deleted").fetchone() == (0,)


def test_a_table_that_was_never_written_is_reported_with_no_snapshot(lake, test_settings):
    lake.execute("CREATE SCHEMA lake.e")
    lake.execute("CREATE TABLE lake.e.never_written (x INTEGER)")
    result = maintain(test_settings, apply=True, older_than=NOW(), keep=1)
    assert by_table(result)["e.never_written"]["snapshots_before"] == 0
    purge_tables(test_settings, allow_main=True)  # the climate job's target too, as in `churned`
    assert maintain(test_settings)["tables"] == []  # a warehouse with no table
