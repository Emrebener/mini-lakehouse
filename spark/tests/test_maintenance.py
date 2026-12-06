"""The maintenance job's guards, without a Spark session: what stops a run from deleting without
--apply, and the order of its result and its final check."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from maintenance import orphan_files, read_plan, refuse_recent_orphans, report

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
