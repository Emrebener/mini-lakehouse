import dataclasses

from mini_lakehouse import catalog
from mini_lakehouse.settings import Settings


def test_child_namespaces_asks_for_a_parent_and_follows_the_pages(monkeypatch, tmp_path):
    S = dataclasses.replace(Settings.from_env(), warehouse="w1", lock_path=tmp_path / "lock")
    asked = []
    pages = {
        "/namespaces?parent=d": {"namespaces": [["d", "n"]], "next-page-token": "t 1"},
        "/namespaces?parent=d&pageToken=t%201": {"namespaces": [["d", "m"]]},
    }

    def rest(settings, path, method="GET", body=None):
        asked.append(path)
        return pages[path]

    monkeypatch.setattr(catalog, "rest", rest)
    assert catalog.child_namespaces(S, "d") == [["d", "n"], ["d", "m"]]
    assert asked == list(pages)
