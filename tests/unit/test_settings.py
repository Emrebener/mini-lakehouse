from mini_lakehouse.settings import REPO_ROOT, Settings

ENV = [
    "LAKEHOUSE_CATALOG_URI",
    "LAKEHOUSE_WAREHOUSE",
    "GHCN_SOURCE_ROOT",
    "LAKEHOUSE_MEMORY_LIMIT",
    "LAKEHOUSE_THREADS",
    "LAKEHOUSE_LOCK_PATH",
    "LAKEHOUSE_MAX_DELETE_SHARE",
    "LAKEHOUSE_COMPACT_DELETE_SHARE",
    "LAKEHOUSE_COMPACT_DELETE_FILES",
    "LAKEHOUSE_COMPACT_SMALL_FILES",
]


def test_defaults(monkeypatch):
    for name in ENV:
        monkeypatch.delenv(name, raising=False)
    s = Settings.from_env()
    assert s.catalog_uri == "http://localhost:8181/catalog"
    assert s.warehouse == "lakehouse"
    assert s.source_root == "s3://noaa-ghcn-pds"
    assert (s.memory_limit, s.threads, s.max_delete_share) == ("3GB", 4, 0.05)
    assert s.lock_path == REPO_ROOT / ".lakehouse.lock"
    assert (s.compact_delete_share, s.compact_delete_files, s.compact_small_files) == (
        0.10,
        100,
        100,
    )


def test_environment_overrides(monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_WAREHOUSE", "test_ab12")
    monkeypatch.setenv("LAKEHOUSE_THREADS", "2")
    monkeypatch.setenv("LAKEHOUSE_MAX_DELETE_SHARE", "1")
    s = Settings.from_env()
    assert (s.warehouse, s.threads, s.max_delete_share) == ("test_ab12", 2, 1.0)


def test_compaction_thresholds_come_from_the_environment(monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_COMPACT_DELETE_SHARE", "0.25")
    monkeypatch.setenv("LAKEHOUSE_COMPACT_DELETE_FILES", "7")
    monkeypatch.setenv("LAKEHOUSE_COMPACT_SMALL_FILES", "3")
    s = Settings.from_env()
    assert (s.compact_delete_share, s.compact_delete_files, s.compact_small_files) == (0.25, 7, 3)


def test_an_empty_warehouse_name_means_the_main_warehouse(monkeypatch):
    # `LAKEHOUSE_WAREHOUSE= make ...` must not slip past the checks that guard the main one.
    monkeypatch.setenv("LAKEHOUSE_WAREHOUSE", "")
    assert Settings.from_env().warehouse == "lakehouse"
