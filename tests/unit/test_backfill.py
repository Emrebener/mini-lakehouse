import pytest

from mini_lakehouse import backfill
from mini_lakehouse.backfill import contiguous_ranges, main, plan
from tests.support.ghcn_fixture import make_source_with_gap


def test_contiguous_ranges():
    assert contiguous_ranges([1750, 1763, 1764, 1765, 2024]) == [
        (1750, 1750),
        (1763, 1765),
        (2024, 2024),
    ]
    assert contiguous_ranges([2025, 2024, 2024]) == [(2024, 2025)]
    assert contiguous_ranges([]) == []


def test_plan_covers_the_published_years_and_nothing_past_the_last_partition(tmp_path):
    src = make_source_with_gap(tmp_path)
    assert plan(src, last_year=2026) == [(2020, 2020), (2024, 2025)]
    assert plan(src, last_year=2024) == [(2020, 2020), (2024, 2024)]


@pytest.fixture
def launches(tmp_path, monkeypatch):
    """The source is the fixture with a gap; `launch` is recorded instead of run."""
    make_source_with_gap(tmp_path)
    monkeypatch.setenv("GHCN_SOURCE_ROOT", str(tmp_path))
    calls: list[tuple[int, int]] = []
    exit_codes: dict[tuple[int, int], int] = {}

    def fake_launch(first: int, last: int) -> int:
        calls.append((first, last))
        return exit_codes.get((first, last), 0)

    monkeypatch.setattr(backfill, "launch", fake_launch)
    return calls, exit_codes


def test_dry_run_prints_the_plan_and_launches_nothing(launches, capsys):
    calls, _ = launches
    assert main(["--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "2020...2020" in out and "2024...2025" in out
    assert calls == []


def test_each_range_is_launched_in_order(launches):
    calls, _ = launches
    assert main([]) == 0
    assert calls == [(2020, 2020), (2024, 2025)]


def test_a_failed_range_stops_the_backfill(launches):
    calls, exit_codes = launches
    exit_codes[(2020, 2020)] = 1
    assert main([]) == 1
    assert calls == [(2020, 2020)]
