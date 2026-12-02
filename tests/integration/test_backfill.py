import pytest

from mini_lakehouse import backfill
from tests.support.ghcn_fixture import BASE, GAP_YEAR, GAP_YEAR_ROWS, make_source_with_gap

pytestmark = pytest.mark.integration


def test_backfill_all_loads_every_published_year_around_the_gaps(
    lake, test_settings, connect_fresh, tmp_path, monkeypatch, capsys
):
    # Years 2020, 2024 and 2025 have files and 2021 to 2023 have none, so one range would fail
    # at 2021. Each range runs as its own `dg launch`, in a Dagster instance of its own.
    root = tmp_path / "noaa"
    make_source_with_gap(root)
    home = tmp_path / "dagster_home"
    home.mkdir()
    monkeypatch.setenv("GHCN_SOURCE_ROOT", str(root))
    monkeypatch.setenv("LAKEHOUSE_WAREHOUSE", test_settings.warehouse)
    monkeypatch.setenv("LAKEHOUSE_LOCK_PATH", str(test_settings.lock_path))
    monkeypatch.setenv("DAGSTER_HOME", str(home))

    assert backfill.main([]) == 0
    assert "3 years with files, in 2 ranges: 2020...2020, 2024...2025" in capsys.readouterr().out
    con = connect_fresh()
    try:
        years = con.execute(
            "SELECT year(obs_date), count(*) FROM lake.raw.ghcn_daily GROUP BY 1 ORDER BY 1"
        ).fetchall()
    finally:
        con.close()
    assert years == [
        (GAP_YEAR, len(GAP_YEAR_ROWS)),
        (2024, len(BASE[2024])),
        (2025, len(BASE[2025])),
    ]
