"""Load every year NOAA publishes into RAW: one `dg launch` per run of consecutive years.

NOAA publishes no files for some years (1751 to 1762, seen on 2026-12-02), and the sync fails any
year without files except the current one, so one partition range from 1750 cannot succeed.
This lists the years that have files, splits them into runs of consecutive years, and launches
`raw/ghcn_daily` over each run as `make backfill` does. It stops at the first run that fails.

It refuses the main warehouse unless `--into-main` is given: dbt builds STAGING and MARTS from
all of its RAW, and the full history there (3.26 billion rows) would go through dbt's slow merge
path on the next build.

    python -m mini_lakehouse.backfill [--dry-run] [--into-main]
"""

import argparse
import subprocess
import sys
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from mini_lakehouse.settings import MAIN_WAREHOUSE, REPO_ROOT, Settings
from mini_lakehouse.source import FIRST_YEAR, GhcnSource

DG = Path(sys.executable).parent / "dg"

INTO_MAIN_REFUSED = f"""\
Not loading the full history into `{MAIN_WAREHOUSE}`, the main warehouse.
dbt builds STAGING and MARTS from all of its RAW: the next `make load` or daily refresh would
merge about 3.26 billion rows through the slow path. Load it into a second warehouse:

    make warehouse NAME=lakehouse_full
    make backfill-all WAREHOUSE=lakehouse_full

To load it into the main warehouse anyway: make backfill-all ARGS=--into-main"""


def contiguous_ranges(years: Iterable[int]) -> list[tuple[int, int]]:
    """Runs of consecutive years as (first, last) pairs, in order."""
    ranges: list[tuple[int, int]] = []
    for year in sorted(set(years)):
        if ranges and year == ranges[-1][1] + 1:
            ranges[-1] = (ranges[-1][0], year)
        else:
            ranges.append((year, year))
    return ranges


def plan(source: GhcnSource, last_year: int) -> list[tuple[int, int]]:
    """The ranges to launch: the source's years with files, from FIRST_YEAR to `last_year`."""
    con = duckdb.connect()
    try:
        if "://" in source.root:
            con.execute("INSTALL httpfs; LOAD httpfs;")
        years = [row[0] for row in con.execute(source.published_years_sql()).fetchall()]
    finally:
        con.close()
    return contiguous_ranges(year for year in years if FIRST_YEAR <= year <= last_year)


def launch(first: int, last: int) -> int:
    """`dg launch` of raw/ghcn_daily over first...last, as `make backfill` runs it. The caller's
    environment (DAGSTER_HOME, LAKEHOUSE_*, GHCN_SOURCE_ROOT) passes through."""
    command = [
        str(DG),
        "launch",
        "--assets",
        "raw/ghcn_daily",
        "--partition-range",
        f"{first}...{last}",
    ]
    return subprocess.run(command, cwd=REPO_ROOT, check=False).returncode


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m mini_lakehouse.backfill",
        description="Load every year the source publishes into raw.ghcn_daily.",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="print the ranges and launch nothing"
    )
    parser.add_argument(
        "--into-main",
        action="store_true",
        help=f"allow the main warehouse, {MAIN_WAREHOUSE} (refused by default)",
    )
    args = parser.parse_args(argv)
    settings = Settings.from_env()
    if settings.warehouse == MAIN_WAREHOUSE and not (args.into_main or args.dry_run):
        print(INTO_MAIN_REFUSED, file=sys.stderr)
        return 2
    source = GhcnSource(settings.source_root)
    last_year = datetime.now(UTC).year
    ranges = plan(source, last_year=last_year)
    if not ranges:
        print(
            f"{source.root}: no years with files from {FIRST_YEAR} to {last_year}; "
            "is GHCN_SOURCE_ROOT right?",
            file=sys.stderr,
        )
        return 1
    years = sum(last - first + 1 for first, last in ranges)
    listed = ", ".join(f"{first}...{last}" for first, last in ranges)
    print(f"{source.root}: {years} years with files, in {len(ranges)} ranges: {listed}", flush=True)
    if args.dry_run:
        return 0
    for first, last in ranges:
        print(f"raw/ghcn_daily {first}...{last}", flush=True)
        code = launch(first, last)
        if code != 0:
            print(
                f"{first}...{last} failed with exit code {code}; later ranges were not launched.",
                file=sys.stderr,
            )
            return code
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
