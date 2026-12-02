import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Settings:
    catalog_uri: str
    warehouse: str
    source_root: str
    memory_limit: str
    threads: int
    lock_path: Path
    max_delete_share: float

    @classmethod
    def from_env(cls) -> "Settings":
        env = os.environ
        return cls(
            catalog_uri=env.get("LAKEHOUSE_CATALOG_URI", "http://localhost:8181/catalog"),
            warehouse=env.get("LAKEHOUSE_WAREHOUSE", "lakehouse"),
            source_root=env.get("GHCN_SOURCE_ROOT", "s3://noaa-ghcn-pds"),
            memory_limit=env.get("LAKEHOUSE_MEMORY_LIMIT", "3GB"),
            # DuckDB threads, in Python and in dbt. Each thread holds memory that cannot spill: at
            # 3GB, dbt's unique test on 35M rows of fct_daily_weather failed 3 of 4 times with 6
            # threads and passed 4 of 4 with 4 (docs/measurements.md).
            threads=int(env.get("LAKEHOUSE_THREADS", "4")),
            lock_path=Path(env.get("LAKEHOUSE_LOCK_PATH", REPO_ROOT / ".lakehouse.lock")),
            max_delete_share=float(env.get("LAKEHOUSE_MAX_DELETE_SHARE", "0.05")),
        )
