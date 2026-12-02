from mini_lakehouse.settings import REPO_ROOT, Settings

ENV = [
    "LAKEHOUSE_CATALOG_URI",
    "LAKEHOUSE_WAREHOUSE",
    "GHCN_SOURCE_ROOT",
    "LAKEHOUSE_MEMORY_LIMIT",
    "LAKEHOUSE_THREADS",
    "LAKEHOUSE_LOCK_PATH",
    "LAKEHOUSE_MAX_DELETE_SHARE",
]


def test_defaults(monkeypatch):
    for name in ENV:
        monkeypatch.delenv(name, raising=False)
    s = Settings.from_env()
    assert s.catalog_uri == "http://localhost:8181/catalog"
    assert s.warehouse == "lakehouse"
    assert s.source_root == "s3://noaa-ghcn-pds"
    assert (s.memory_limit, s.threads, s.max_delete_share) == ("3GB", 6, 0.05)
    assert s.lock_path == REPO_ROOT / ".lakehouse.lock"


def test_environment_overrides(monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_WAREHOUSE", "test_ab12")
    monkeypatch.setenv("LAKEHOUSE_THREADS", "2")
    monkeypatch.setenv("LAKEHOUSE_MAX_DELETE_SHARE", "1")
    s = Settings.from_env()
    assert (s.warehouse, s.threads, s.max_delete_share) == ("test_ab12", 2, 1.0)
