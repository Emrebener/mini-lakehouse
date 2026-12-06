import json
import subprocess

import pytest

from mini_lakehouse.settings import REPO_ROOT
from mini_lakehouse.spark_runtime import SparkJobFailed

from .conftest import load_raw

pytestmark = [pytest.mark.integration, pytest.mark.spark]


def test_spark_reads_what_duckdb_wrote_with_no_storage_key(lake, src, spark_job):
    load_raw(lake, src)
    result = spark_job("ping.py", "lake.raw.ghcn_daily", "lake.raw.ghcn_stations")
    assert result["spark"] == "4.1.4"
    assert result["rows"] == {"lake.raw.ghcn_daily": 10, "lake.raw.ghcn_stations": 5}


def test_two_catalogs_in_one_session(lake, src, spark_job, test_settings):
    load_raw(lake, src)
    w = test_settings.warehouse
    result = spark_job(
        "ping.py",
        "lake.raw.ghcn_states",
        "source.raw.ghcn_countries",
        catalogs={"lake": w, "source": w},
        read_only=("source",),
    )
    assert result["rows"] == {"lake.raw.ghcn_states": 3, "source.raw.ghcn_countries": 3}


def test_a_failed_job_s_own_message_reaches_the_exception(spark_job):
    # spark-submit prints what the Python job writes to stderr on its own stdout.
    with pytest.raises(SparkJobFailed, match="Usage: ping.py"):
        spark_job("ping.py")


def test_the_spark_service_gets_no_secret_and_publishes_no_port():
    config = json.loads(
        subprocess.run(
            ["docker", "compose", "--profile", "spark", "config", "--format", "json"],
            capture_output=True,
            text=True,
            check=True,
            cwd=REPO_ROOT,
        ).stdout
    )
    service = config["services"]["spark"]
    assert not service.get("environment") and not service.get("ports")
    assert service["profiles"] == ["spark"]


def test_make_up_does_not_start_spark():
    names = subprocess.run(
        ["docker", "compose", "ps", "--services"],
        capture_output=True,
        text=True,
        check=True,
        cwd=REPO_ROOT,
    ).stdout.split()
    assert "spark" not in names
