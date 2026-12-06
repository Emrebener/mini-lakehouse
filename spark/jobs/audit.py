"""The maintenance audit: before expiry deletes anything, which snapshots expire and which files
only those snapshots reference.

Pure functions on DataFrames, with no catalog: the job passes in a table's snapshots and files,
and the tests pass in a few rows of their own.
"""

from datetime import datetime

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def snapshots_to_expire(snapshots: DataFrame, cutoff: datetime, keep: int) -> DataFrame:
    """Of one table's snapshots, one expires when it was committed before the cutoff and is not
    among the newest `keep`, and the newest one never expires, even with `keep` 0."""
    # All the snapshots numbered together: position 1 is the newest. Two committed at the same
    # instant are ordered by ID, so every run numbers them the same way.
    newest_first = Window.orderBy(F.col("committed_at").desc(), F.col("snapshot_id").desc())
    numbered = snapshots.withColumn("position", F.row_number().over(newest_first))
    old = F.col("committed_at") < F.lit(cutoff)
    # max(keep, 1): Iceberg never expires a table's current snapshot.
    not_kept = F.col("position") > max(keep, 1)
    return numbered.where(old & not_kept).select("snapshot_id")


def files_only_expired(files: DataFrame, expire: DataFrame) -> DataFrame:
    """A file is freed when only expiring snapshots reference it: the files of the expiring
    snapshots, less every file that a kept snapshot references too."""
    expiring_files = files.join(expire, "snapshot_id", "left_semi")
    kept_files = files.join(expire, "snapshot_id", "left_anti")
    return (
        expiring_files.join(kept_files, "file_path", "left_anti")
        .select("file_path", "content", "file_size_in_bytes")
        .distinct()
    )
