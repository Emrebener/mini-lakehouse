"""The maintenance job's guards, without a Spark session: what stops a run from deleting without
--apply, and the order of its result and its final check."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from maintenance import expire_snapshots, orphan_files, read_plan, refuse_recent_orphans, report

# The three settings that the runner always passes.
SETTINGS = ["--expire-days", "7", "--keep", "5", "--orphan-days", "3"]


def plan(*args):
    return read_plan([*SETTINGS, *args])


def an_hour_ago() -> str:
    return (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()


class RecordingSpark:
    """Stands in for a session: records each SQL statement and returns no rows. It has no
    gateway to the JVM, so a call through Iceberg's Action API fails."""

    def __init__(self):
        self.statements = []

    def sql(self, statement):
        self.statements.append(statement)
        return SimpleNamespace(collect=list)  # collect() returns [], no rows


class ExpiringSpark(RecordingSpark):
    """A RecordingSpark that answers every statement with the expiry procedure's one row of
    counts."""

    COUNTS = SimpleNamespace(
        deleted_data_files_count=3,
        deleted_position_delete_files_count=1,
        deleted_equality_delete_files_count=0,
        deleted_manifest_files_count=2,
        deleted_manifest_lists_count=4,
    )

    def sql(self, statement):
        self.statements.append(statement)
        return SimpleNamespace(first=lambda: self.COUNTS)


def test_expiry_sends_iceberg_the_cutoff_and_the_count_to_keep():
    # Iceberg's own default is to keep 1 snapshot: without retain_last, the weekly schedule's
    # keep of 5 would never reach the procedure.
    spark = ExpiringSpark()
    deleted = expire_snapshots(
        spark, "raw.t", plan("--older-than", "2026-12-06T18:25:23.123456+00:00")
    )
    [statement] = spark.statements
    assert statement.startswith("CALL lake.system.expire_snapshots(table => 'lake.raw.t', ")
    assert "older_than => TIMESTAMP '2026-12-06 18:25:23.123000'" in statement  # to the ms
    assert "retain_last => 5" in statement  # SETTINGS' --keep
    assert deleted == {
        "deleted_data_files": 3,
        "deleted_delete_files": 1,
        "deleted_manifests": 2,
        "deleted_manifest_lists": 4,
    }


def test_a_recent_orphan_cutoff_is_refused_without_the_flag():
    with pytest.raises(SystemExit, match="24 hours"):
        refuse_recent_orphans(plan("--orphans-older-than", an_hour_ago(), "--apply"))


def test_the_flag_for_recent_orphans_is_refused_without_apply():
    # Iceberg's Action API has no dry run: without this refusal a dry run would delete.
    recent = plan("--orphans-older-than", an_hour_ago(), "--allow-recent-orphans")
    with pytest.raises(SystemExit, match="--apply"):
        refuse_recent_orphans(recent)


def test_the_orphan_step_lists_only_without_apply():
    spark = RecordingSpark()
    orphan_files(spark, "raw.t", plan())
    orphan_files(spark, "raw.t", plan("--apply"))
    dry, applied = spark.statements
    assert "remove_orphan_files(table => 'lake.raw.t'" in dry
    assert "dry_run => true" in dry and "dry_run => false" in applied


def test_the_orphan_step_on_its_own_never_deletes_recent_orphans_without_apply():
    spark = RecordingSpark()
    recent = plan("--orphans-older-than", an_hour_ago(), "--allow-recent-orphans")
    with pytest.raises(SystemExit, match="--apply"):
        orphan_files(spark, "raw.t", recent)
    assert spark.statements == []


def test_the_result_is_printed_before_a_failed_check(capsys):
    entry = {
        "table": "raw.t",
        "predicted_files": 2,
        "deleted_data_files": 1,
        "deleted_delete_files": 0,
    }
    with pytest.raises(SystemExit, match="raw.t: predicted 2, deleted 1 data and 0 delete"):
        report(plan("--apply"), [entry])
    assert capsys.readouterr().out.startswith('RESULT {"job": "maintenance", "applied": true')
