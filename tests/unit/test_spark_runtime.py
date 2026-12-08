import dataclasses
import json
import subprocess
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from mini_lakehouse import spark_runtime
from mini_lakehouse.lakehouse import writer_lock
from mini_lakehouse.settings import Settings
from mini_lakehouse.spark_runtime import (
    ReadOnlyWarehouse,
    SparkJobFailed,
    SparkUnavailable,
    catalog_conf,
    climate,
    maintain,
    maintenance_line,
    parse_result,
    run_spark,
    spark_command,
)


@pytest.fixture
def S(tmp_path):
    return dataclasses.replace(Settings.from_env(), warehouse="w1", lock_path=tmp_path / "lock")


class FakeRun:
    """Stands in for subprocess.run: records every call and answers with the chosen values.

    `docker image inspect` exits 0, or 1 when `image_missing`. Any other command gets
    `completed()`, or whatever `side_effect` returns when one is set.
    """

    def __init__(self):
        self.calls = []
        self.returncode = 0
        self.stdout = ""
        self.stderr = ""
        self.image_missing = False
        self.side_effect = None

    def completed(self):
        return subprocess.CompletedProcess([], self.returncode, self.stdout, self.stderr)

    def __call__(self, *args, **kwargs):
        self.calls.append(SimpleNamespace(args=args, kwargs=kwargs))
        command = args[0]
        if command[:3] == ["docker", "image", "inspect"]:
            return subprocess.CompletedProcess(command, int(self.image_missing), "", "")
        if self.side_effect is not None:
            return self.side_effect(*args, **kwargs)
        return self.completed()


@pytest.fixture
def fake_run(monkeypatch):
    fake = FakeRun()
    monkeypatch.setattr(spark_runtime.subprocess, "run", fake)
    return fake


def test_catalog_conf_is_exactly_the_verified_settings():
    assert catalog_conf("lake", "w1") == {
        "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lake.catalog-impl": "org.apache.iceberg.rest.RESTCatalog",
        "spark.sql.catalog.lake.uri": "http://lakekeeper:8181/catalog",
        "spark.sql.catalog.lake.warehouse": "w1",
        "spark.sql.catalog.lake.header.X-Iceberg-Access-Delegation": "vended-credentials",
    }
    extra = catalog_conf("source", "w2", read_only=True)
    assert extra["spark.sql.catalog.source.rest-metrics-reporting-enabled"] == "false"


def test_command_runs_spark_submit_in_the_compose_service(S):
    cmd = spark_command("maintenance.py", ["--apply"], S, {"lake": "w1"})
    assert cmd[:7] == ["docker", "compose", "--profile", "spark", "run", "--rm", "-T"]
    assert ["-e", "LAKEHOUSE_SPARK_RUNTIME=1"] == cmd[7:9]
    assert cmd[9:11] == ["spark", "/opt/spark/bin/spark-submit"]
    assert cmd[cmd.index("--master") + 1] == "local[2]"
    assert cmd[cmd.index("--driver-memory") + 1] == "1g"
    assert "spark.sql.session.timeZone=UTC" in cmd
    assert (
        "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        in cmd
    )
    assert cmd[-2:] == ["/opt/mini-lakehouse/spark/jobs/maintenance.py", "--apply"]


def test_no_storage_key_anywhere_in_the_command(S):
    text = " ".join(spark_command("ping.py", [], S, {"lake": "w1"})).lower()
    for word in ("access-key", "secret", "session-token", "seaweed", "aws_"):
        assert word not in text


def test_parse_result_takes_the_last_result_line():
    out = 'noise\nRESULT {"a": 1}\nmore\nRESULT {"a": 2}\n'
    assert parse_result(out) == {"a": 2}
    with pytest.raises(SparkJobFailed):
        parse_result("no result here")


def test_a_result_line_that_is_not_json_fails_the_job():
    with pytest.raises(SparkJobFailed, match="not JSON"):
        parse_result("RESULT {not json\n")


def test_a_writing_job_refuses_a_read_only_warehouse_before_anything_runs(S, fake_run):
    with pytest.raises(ReadOnlyWarehouse, match="lakehouse_full"):
        run_spark("maintenance.py", [], S, catalogs={"lake": "lakehouse_full"}, writes=True)
    assert fake_run.calls == []


def test_a_read_only_catalog_may_be_on_the_list(S, fake_run):
    fake_run.stdout = 'RESULT {"ok": true}\n'
    result = run_spark(
        "climate.py",
        [],
        S,
        catalogs={"lake": "w1", "source": "lakehouse_full"},
        writes=True,
        read_only=("source",),
    )
    assert result == {"ok": True}


def test_a_writing_job_holds_the_writer_lock_and_a_reading_one_does_not(S, fake_run):
    fake_run.stdout = "RESULT {}\n"
    with writer_lock(S):
        run_spark("ping.py", [], S, catalogs={"lake": "w1"}, writes=False)  # does not wait

    def assert_locked(*a, **k):  # called as subprocess.run: the lock must be taken by now
        with pytest.raises(TimeoutError), writer_lock(S, timeout_seconds=0.2):
            pass
        return fake_run.completed()

    fake_run.side_effect = assert_locked
    run_spark("maintenance.py", [], S, catalogs={"lake": "w1"}, writes=True)


def test_the_memory_limit_reaches_compose_through_the_environment(S, fake_run):
    fake_run.stdout = "RESULT {}\n"
    run_spark("ping.py", [], S, catalogs={"lake": "w1"}, writes=False)
    assert fake_run.calls[-1].kwargs["env"]["LAKEHOUSE_SPARK_MEMORY"] == "3g"


def test_exit_137_is_reported_as_the_memory_limit(S, fake_run):
    fake_run.returncode = 137
    with pytest.raises(SparkJobFailed, match="memory limit of 3g.*LAKEHOUSE_SPARK_MEMORY"):
        run_spark("ping.py", [], S, catalogs={"lake": "w1"}, writes=False)


def test_a_missing_image_or_docker_fails_before_the_lock_naming_make_spark_image(S, fake_run):
    fake_run.image_missing = True  # `docker image inspect mini-lakehouse-spark` exits 1
    # The lock is held here, so a runner that asked for it first would time out.
    with writer_lock(S), pytest.raises(SparkUnavailable, match="make spark-image"):
        run_spark("maintenance.py", [], S, catalogs={"lake": "w1"}, writes=True)


def test_without_a_docker_command_the_runner_names_make_spark_image(S, monkeypatch):
    def no_docker(*args, **kwargs):
        raise FileNotFoundError(2, "No such file or directory", "docker")

    monkeypatch.setattr(spark_runtime.subprocess, "run", no_docker)
    with pytest.raises(SparkUnavailable, match="make spark-image"):
        run_spark("ping.py", [], S, catalogs={"lake": "w1"}, writes=False)


def test_a_failed_job_carries_the_last_40_lines_of_each_stream(S, fake_run):
    # Later tests match on the job's own error text, so it must be in the exception's message.
    # spark-submit prints the Python job's output, its errors included, on stdout; Spark's log
    # goes to stderr.
    fake_run.returncode = 1
    fake_run.stderr = "".join(f"log {n}\n" for n in range(50))
    fake_run.stdout = "".join(f"job {n}\n" for n in range(50))
    with pytest.raises(SparkJobFailed, match="job 49") as err:
        run_spark("ping.py", [], S, catalogs={"lake": "w1"}, writes=False)
    assert err.value.returncode == 1
    assert err.value.output_tail.splitlines() == [
        *(f"log {n}" for n in range(10, 50)),
        *(f"job {n}" for n in range(10, 50)),
    ]
    assert "log 9\n" not in str(err.value) and "job 9\n" not in str(err.value)


def test_a_job_that_prints_no_result_fails_with_its_stderr(S, fake_run):
    fake_run.stderr = "WARN the job ended early\n"
    with pytest.raises(SparkJobFailed, match="the job ended early"):
        run_spark("ping.py", [], S, catalogs={"lake": "w1"}, writes=False)


def test_maintain_passes_the_retention_settings_and_writes_only_when_applying(S, fake_run):
    fake_run.stdout = 'RESULT {"job": "maintenance", "tables": []}\n'
    maintain(S)
    args = fake_run.calls[-1].args[0]
    assert args[args.index("--expire-days") + 1] == "7"
    assert args[args.index("--keep") + 1] == "5"
    assert args[args.index("--orphan-days") + 1] == "3"
    assert "--apply" not in args and "--allow-recent-orphans" not in args
    with writer_lock(S):  # a dry run takes no lock
        maintain(S)
    maintain(S, apply=True, keep=1, tables=["marts.fct_daily_weather"])
    args = fake_run.calls[-1].args[0]
    assert "--apply" in args and args[args.index("--tables") + 1] == "marts.fct_daily_weather"
    # The job's argparse keeps the last --keep, so the override must come after the setting's.
    keeps = [args[n + 1] for n, arg in enumerate(args) if arg == "--keep"]
    assert keeps == ["5", "1"]


def test_maintain_with_apply_is_refused_on_a_read_only_warehouse(S, fake_run):
    # apply must reach run_spark as writes=True: the read-only refusal and the lock depend on it.
    full = dataclasses.replace(
        S, warehouse="lakehouse_full", read_only_warehouses=("lakehouse_full",)
    )
    with pytest.raises(ReadOnlyWarehouse, match="lakehouse_full"):
        maintain(full, apply=True)
    assert fake_run.calls == []


@pytest.mark.parametrize(
    "override",
    [
        {"older_than": datetime(2026, 12, 6, tzinfo=UTC)},
        {"keep": 1},
        {"orphans_older_than": datetime(2026, 12, 6, tzinfo=UTC)},
        {"tables": ["raw.ghcn_daily"]},
    ],
)
def test_a_one_off_retention_on_the_main_warehouse_is_refused_unless_allowed(S, fake_run, override):
    # A cutoff of now and keep 1, pasted into a session on the main warehouse, would expire
    # nearly all of raw.ghcn_daily's snapshots for good.
    main = dataclasses.replace(S, warehouse="lakehouse")
    with pytest.raises(ValueError, match=r"main warehouse.*allow_main=True \(--allow-main\)"):
        maintain(main, apply=True, **override)
    assert fake_run.calls == []  # refused before Docker, the lock or the container
    fake_run.stdout = 'RESULT {"job": "maintenance", "tables": []}\n'
    maintain(main, apply=True, allow_main=True, **override)
    assert "--apply" in fake_run.calls[-1].args[0]


def test_the_retention_settings_and_a_dry_run_on_the_main_warehouse_need_no_flag(S, fake_run):
    fake_run.stdout = 'RESULT {"job": "maintenance", "tables": []}\n'
    main = dataclasses.replace(S, warehouse="lakehouse")
    # What the op of weekly_spark_maintenance calls (defs/maintenance.py), and what
    # `make maintain ARGS=--apply` does.
    maintain(main, apply=True)
    assert "--apply" in fake_run.calls[-1].args[0]
    # A dry run only reads, whatever the retention.
    maintain(main, older_than=datetime(2026, 12, 6, tzinfo=UTC), keep=1, tables=["raw.ghcn_daily"])
    assert "--apply" not in fake_run.calls[-1].args[0]
    # Another warehouse needs no flag.
    maintain(S, apply=True, keep=1)
    assert "--apply" in fake_run.calls[-1].args[0]


def test_the_cli_passes_allow_main(S, fake_run, monkeypatch, capsys):
    main = dataclasses.replace(S, warehouse="lakehouse")
    monkeypatch.setattr(spark_runtime.Settings, "from_env", lambda: main)
    fake_run.stdout = 'RESULT {"applied": true, "tables": []}\n'
    with pytest.raises(ValueError, match="--allow-main"):
        spark_runtime.main(["maintain", "--apply", "--keep", "1"])
    assert fake_run.calls == []
    assert spark_runtime.main(["maintain", "--apply", "--keep", "1", "--allow-main"]) == 0
    assert "--apply" in fake_run.calls[-1].args[0]


def test_the_cli_has_no_flag_for_recent_orphans(fake_run, capsys):
    with pytest.raises(SystemExit) as err:
        spark_runtime.main(["maintain", "--allow-recent-orphans"])
    assert err.value.code == 2  # argparse's usage error
    assert fake_run.calls == []


def test_the_cli_prints_a_line_per_table_and_a_total(S, fake_run, monkeypatch, capsys):
    monkeypatch.setattr(spark_runtime.Settings, "from_env", lambda: S)
    daily = {
        "table": "raw.ghcn_daily",
        "snapshots_before": 4,
        "predicted_files": 6,
        "predicted_bytes": 12345,
        "orphans": [],
    }
    states = {
        "table": "raw.ghcn_states",
        "snapshots_before": 1,
        "predicted_files": 1,
        "predicted_bytes": 100,
        "orphans": ["s3://lakehouse/w/t/data/stray.parquet"],
    }
    result = {"applied": False, "tables": [daily, states]}
    fake_run.stdout = "RESULT " + json.dumps(result) + "\n"
    assert spark_runtime.main(["maintain", "--keep", "1", "--tables", "raw.ghcn_daily"]) == 0
    args = fake_run.calls[-1].args[0]
    assert args[args.index("--tables") + 1] == "raw.ghcn_daily"
    daily_line, states_line, total = capsys.readouterr().out.splitlines()
    assert daily_line == (
        "raw.ghcn_daily: 4 snapshots; expiry would free 6 files, 12,345 bytes; "
        "0 orphan files to remove"
    )
    assert states_line == (
        "raw.ghcn_states: 1 snapshot; expiry would free 1 file, 100 bytes; 1 orphan file to remove"
    )
    assert total == (
        "Total, 2 tables: expiry would free 7 files, 12,445 bytes; 1 orphan file to remove. "
        "A dry run: nothing was changed (--apply deletes them)."
    )


def test_an_applied_run_prints_the_snapshots_before_and_after_and_what_was_freed(capsys):
    # The lines EXERCISES.md exercises 8 and 9 quote, and the op of weekly_spark_maintenance logs.
    daily = {
        "table": "raw.ghcn_daily",
        "snapshots_before": 3,
        "snapshots_after": 2,
        "predicted_files": 0,
        "predicted_bytes": 0,
        "orphans": [],
    }
    fact = {
        "table": "marts.fct_daily_weather",
        "snapshots_before": 2,
        "snapshots_after": 1,
        "predicted_files": 1,
        "predicted_bytes": 1234,
        "orphans": ["s3://lakehouse/w/t/data/stray.parquet"],
    }
    assert maintenance_line(daily, applied=True) == (
        "raw.ghcn_daily: 3 -> 2 snapshots; expiry freed 0 files, 0 bytes; 0 orphan files removed"
    )
    spark_runtime.print_maintenance({"applied": True, "tables": [daily, fact]})
    assert capsys.readouterr().out.splitlines() == [
        "raw.ghcn_daily: 3 -> 2 snapshots; expiry freed 0 files, 0 bytes; 0 orphan files removed",
        (
            "marts.fct_daily_weather: 2 -> 1 snapshots; expiry freed 1 file, 1,234 bytes; "
            "1 orphan file removed"
        ),
        "Total, 2 tables: expiry freed 1 file, 1,234 bytes; 1 orphan file removed.",
    ]


def test_climate_reads_the_source_and_writes_the_target_under_the_lock(S, fake_run):
    fake_run.stdout = 'RESULT {"job": "climate"}\n'
    climate(S)
    args = " ".join(fake_run.calls[-1].args[0])
    assert "spark.sql.catalog.source.warehouse=lakehouse_full" in args
    assert "spark.sql.catalog.source.rest-metrics-reporting-enabled=false" in args
    assert "spark.sql.catalog.lake.warehouse=lakehouse_climate" in args
    assert "--normal-first 1991 --normal-last 2020" in args
    with pytest.raises(ReadOnlyWarehouse):
        climate(S, target="lakehouse_full")


def test_climate_passes_the_namespace_and_months_only(S, fake_run):
    fake_run.stdout = 'RESULT {"job": "climate"}\n'
    climate(S, source="w1", target="w2", namespace="climate_check", months_only=True)
    args = fake_run.calls[-1].args[0]
    assert args[args.index("--namespace") + 1] == "climate_check" and "--months-only" in args
    joined = " ".join(args)
    assert "spark.sql.catalog.source.warehouse=w1" in joined
    assert "spark.sql.catalog.lake.warehouse=w2" in joined


def test_the_climate_cli_prints_the_source_rows_and_a_line_per_table(
    S, fake_run, monkeypatch, capsys
):
    monkeypatch.setattr(spark_runtime.Settings, "from_env", lambda: S)
    month = {"created": True, "rows": 4, "inserted": 4, "updated": 0, "deleted": 0}
    normal = {"created": False, "rows": 2, "inserted": 0, "updated": 0, "deleted": 0}
    result = {
        "job": "climate",
        "source_rows": 1234,
        "tables": {
            "station_month": month | {"snapshot_id": 123},
            "station_normal": normal | {"snapshot_id": None},
        },
    }
    fake_run.stdout = "RESULT " + json.dumps(result) + "\n"
    assert spark_runtime.main(["climate"]) == 0
    assert "spark.sql.catalog.lake.warehouse=lakehouse_climate" in fake_run.calls[-1].args[0]
    assert capsys.readouterr().out.splitlines() == [
        "Source: 1,234 rows in raw.ghcn_daily (its current snapshot's total-records)",
        "station_month: 4 rows; 4 inserted, 0 updated, 0 deleted; created in snapshot 123",
        "station_normal: 2 rows; 0 inserted, 0 updated, 0 deleted; nothing to write",
    ]


def test_climate_passes_explain_only_when_asked(S, fake_run):
    fake_run.stdout = 'RESULT {"job": "climate"}\n'
    climate(S)
    assert "--explain" not in fake_run.calls[-1].args[0]
    climate(S, explain=True)
    assert "--explain" in fake_run.calls[-1].args[0]


def test_the_climate_cli_prints_the_plan_after_the_tables(S, fake_run, monkeypatch, capsys):
    monkeypatch.setattr(spark_runtime.Settings, "from_env", lambda: S)
    month = {"created": False, "rows": 4, "inserted": 0, "updated": 0, "deleted": 0}
    result = {
        "job": "climate",
        "source_rows": 10,
        "plan": "== Physical Plan ==\nExchange hashpartitioning(station_id#0, 200)",
        "tables": {"station_month": month | {"snapshot_id": None}},
    }
    fake_run.stdout = "RESULT " + json.dumps(result) + "\n"
    assert spark_runtime.main(["climate", "--explain"]) == 0
    assert "--explain" in fake_run.calls[-1].args[0]
    assert capsys.readouterr().out.splitlines() == [
        "Source: 10 rows in raw.ghcn_daily (its current snapshot's total-records)",
        "station_month: 4 rows; 0 inserted, 0 updated, 0 deleted; nothing to write",
        "The plan of station_month's query, from RAW:",
        "== Physical Plan ==",
        "Exchange hashpartitioning(station_id#0, 200)",
    ]


def test_climate_passes_the_delete_guard_and_the_override_only_when_asked(S, fake_run):
    fake_run.stdout = 'RESULT {"job": "climate"}\n'
    climate(dataclasses.replace(S, max_delete_share=0.25))
    args = fake_run.calls[-1].args[0]
    assert args[args.index("--max-delete-share") + 1] == "0.25"
    assert "--allow-mass-delete" not in args
    climate(S, allow_mass_delete=True)
    assert "--allow-mass-delete" in fake_run.calls[-1].args[0]


def test_the_climate_cli_takes_the_override(S, fake_run, monkeypatch, capsys):
    monkeypatch.setattr(spark_runtime.Settings, "from_env", lambda: S)
    result = {"job": "climate", "source_rows": 0, "tables": {}}
    fake_run.stdout = "RESULT " + json.dumps(result) + "\n"
    assert spark_runtime.main(["climate", "--allow-mass-delete"]) == 0
    assert "--allow-mass-delete" in fake_run.calls[-1].args[0]
