import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
# The warehouse that `make up` creates, and that dbt builds STAGING and MARTS in.
MAIN_WAREHOUSE = "lakehouse"


@dataclass(frozen=True)
class Settings:
    catalog_uri: str
    warehouse: str
    source_root: str
    memory_limit: str
    threads: int
    lock_path: Path
    max_delete_share: float
    # When a partition needs compaction (maintenance.py): its position-delete rows reach this
    # share of its data rows, it holds this many delete files, or it holds more than this many
    # small data files that a rewrite can merge.
    compact_delete_share: float
    compact_delete_files: int
    compact_small_files: int

    @classmethod
    def from_env(cls) -> "Settings":
        env = os.environ
        return cls(
            catalog_uri=env.get("LAKEHOUSE_CATALOG_URI", "http://localhost:8181/catalog"),
            # Empty counts as unset, as in the Makefile, so it cannot slip past the backfill's
            # refusal of the main warehouse.
            warehouse=env.get("LAKEHOUSE_WAREHOUSE") or MAIN_WAREHOUSE,
            source_root=env.get("GHCN_SOURCE_ROOT", "s3://noaa-ghcn-pds"),
            memory_limit=env.get("LAKEHOUSE_MEMORY_LIMIT", "3GB"),
            # DuckDB threads, in Python and in dbt. Each thread holds memory that cannot spill: at
            # 3GB, dbt's unique test on 35M rows of fct_daily_weather failed 3 of 4 times with 6
            # threads and passed 4 of 4 with 4 (docs/measurements.md).
            threads=int(env.get("LAKEHOUSE_THREADS", "4")),
            lock_path=Path(env.get("LAKEHOUSE_LOCK_PATH", REPO_ROOT / ".lakehouse.lock")),
            max_delete_share=float(env.get("LAKEHOUSE_MAX_DELETE_SHARE", "0.05")),
            # A daily refresh adds about one delete file and one small data file to each
            # partition it changes, so the two counts take about 100 days of changes to reach.
            compact_delete_share=float(env.get("LAKEHOUSE_COMPACT_DELETE_SHARE", "0.10")),
            compact_delete_files=int(env.get("LAKEHOUSE_COMPACT_DELETE_FILES", "100")),
            compact_small_files=int(env.get("LAKEHOUSE_COMPACT_SMALL_FILES", "100")),
        )
