"""What every job script shares: the runner check, the session, and the result line.

A job runs only under the host's runner, `python -m mini_lakehouse.spark_runtime`. The runner
takes the writer lock for a job that writes, builds the catalog settings, and sets
SPARK_ENV_MARKER in the container. The job prints its result once, as RESULT_PREFIX and one
line of JSON, which the runner parses: at the end, or just before a final check that may fail the
job. The two names are the runner's own; this file runs on the image's Python 3.10 and cannot
import the host package.
"""

import json
import os

from pyspark.sql import SparkSession

SPARK_ENV_MARKER = "LAKEHOUSE_SPARK_RUNTIME"
RESULT_PREFIX = "RESULT "


def require_runtime() -> None:
    """Stop unless the runner started this job, so no job runs around the writer lock."""
    if SPARK_ENV_MARKER not in os.environ:
        raise SystemExit(
            "Spark jobs run only through `python -m mini_lakehouse.spark_runtime`, which takes "
            f"the writer lock for a job that writes. {SPARK_ENV_MARKER} is not set, so this job "
            "was started some other way. Nothing was done."
        )


def build_session(app: str) -> SparkSession:
    """The job's session. Its catalog and time-zone settings come from the runner's --conf flags.

    The UI stays off: the service publishes no port, so nobody could open it.
    """
    require_runtime()
    spark = SparkSession.builder.appName(app).config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def emit_result(result: dict) -> None:
    """Print the job's result as RESULT_PREFIX and one line of JSON. Call it last, or only
    before a final check that fails the job: the runner's error then carries the line."""
    print(RESULT_PREFIX + json.dumps(result), flush=True)
