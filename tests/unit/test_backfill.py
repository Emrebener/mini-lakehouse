import subprocess

import pytest

from mini_lakehouse import backfill
from mini_lakehouse.backfill import contiguous_ranges, main, plan
from mini_lakehouse.settings import REPO_ROOT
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
    """The source is the fixture with a gap, the warehouse a second one; `launch` is recorded
    instead of run."""
    make_source_with_gap(tmp_path)
    monkeypatch.setenv("GHCN_SOURCE_ROOT", str(tmp_path))
    monkeypatch.setenv("LAKEHOUSE_WAREHOUSE", "lakehouse_full")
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


def test_the_main_warehouse_is_refused_without_the_flag(launches, monkeypatch, capsys):
    # dbt builds STAGING and MARTS from all of the main warehouse's RAW: 3.26 billion rows there
    # would go through the slow merge path on the next build.
    calls, _ = launches
    monkeypatch.delenv("LAKEHOUSE_WAREHOUSE")
    assert main([]) == 2
    err = capsys.readouterr().err
    assert "lakehouse" in err and "--into-main" in err and "make warehouse NAME=" in err
    assert calls == []
    monkeypatch.setenv("LAKEHOUSE_WAREHOUSE", "lakehouse")
    assert main([]) == 2
    assert calls == []


def test_the_main_warehouse_with_the_flag(launches, monkeypatch):
    calls, _ = launches
    monkeypatch.delenv("LAKEHOUSE_WAREHOUSE")
    assert main(["--into-main"]) == 0
    assert calls == [(2020, 2020), (2024, 2025)]


def test_a_dry_run_needs_no_flag(launches, monkeypatch):
    calls, _ = launches
    monkeypatch.delenv("LAKEHOUSE_WAREHOUSE")
    assert main(["--dry-run"]) == 0
    assert calls == []


def make_dry_run(*args: str) -> str:
    """The commands `make` would run, without running them."""
    return subprocess.run(
        ["make", "-n", *args], cwd=REPO_ROOT, capture_output=True, text=True, check=True
    ).stdout


def test_backfills_into_a_second_warehouse_record_runs_in_its_own_instance(monkeypatch):
    monkeypatch.delenv("LAKEHOUSE_WAREHOUSE", raising=False)
    main_home = f"DAGSTER_HOME={REPO_ROOT}/.dagster_home "
    other_home = f"DAGSTER_HOME={REPO_ROOT}/.dagster_homes/lakehouse_full "
    for target in ("backfill-all", "backfill YEARS=2024...2025"):
        default = make_dry_run(*target.split())
        assert f"LAKEHOUSE_WAREHOUSE=lakehouse {main_home}" in default
        other = make_dry_run(*target.split(), "WAREHOUSE=lakehouse_full")
        assert f"LAKEHOUSE_WAREHOUSE=lakehouse_full {other_home}" in other
        assert f"cp .dagster_home/dagster.yaml {REPO_ROOT}/.dagster_homes/lakehouse_full/" in other
    monkeypatch.setenv("LAKEHOUSE_WAREHOUSE", "lakehouse_full")
    assert other_home in make_dry_run("backfill-all")


def test_an_empty_warehouse_name_is_refused_too(launches, monkeypatch):
    calls, _ = launches
    monkeypatch.setenv("LAKEHOUSE_WAREHOUSE", "")
    assert main([]) == 2
    assert calls == []


@pytest.mark.parametrize("args", [[], ["--dry-run"]])
def test_a_source_without_years_fails(tmp_path, monkeypatch, capsys, args):
    # A wrong GHCN_SOURCE_ROOT lists nothing; that is an error, not a backfill of nothing.
    monkeypatch.setenv("GHCN_SOURCE_ROOT", str(tmp_path / "empty"))
    monkeypatch.setenv("LAKEHOUSE_WAREHOUSE", "lakehouse_full")
    monkeypatch.setattr(backfill, "launch", lambda first, last: pytest.fail("launched"))
    assert main(args) == 1
    assert "no years with files" in capsys.readouterr().err
