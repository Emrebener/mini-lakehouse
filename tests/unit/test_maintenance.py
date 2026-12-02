"""When a partition needs compaction: judged per partition, by what its deletes cost (spec 10)."""

import dataclasses

from mini_lakehouse.maintenance import PartitionFiles, Thresholds, compaction_reasons
from mini_lakehouse.settings import Settings

DEFAULTS = Thresholds.from_settings(Settings.from_env())

# A year partition as a daily refresh leaves it: the year's file, plus one small data file and
# one delete file per day that changed a few of its rows.
YEAR = PartitionFiles(
    data_files=8,
    data_rows=36_000_000,
    delete_files=7,
    deleted_rows=20,
    small_files=7,
    reachable=True,
    older_spec=False,
)


def test_the_defaults():
    assert DEFAULTS == Thresholds(delete_share=0.10, delete_files=100, small_files=100)


def test_a_few_delete_files_with_a_tiny_deleted_share_need_nothing():
    assert compaction_reasons([YEAR, YEAR], DEFAULTS) == []


def test_a_partition_past_the_deleted_share_needs_compaction():
    heavy = dataclasses.replace(YEAR, data_rows=1_000, deleted_rows=100)  # exactly 10%
    assert compaction_reasons([YEAR, heavy], DEFAULTS) == [
        "1 partition with at least 10% of its rows deleted"
    ]
    lighter = dataclasses.replace(heavy, deleted_rows=99)
    assert compaction_reasons([YEAR, lighter], DEFAULTS) == []


def test_a_partition_past_the_delete_file_count_needs_compaction():
    many = dataclasses.replace(YEAR, delete_files=100)
    assert compaction_reasons([many, many], DEFAULTS) == [
        "2 partitions with at least 100 delete files"
    ]
    assert compaction_reasons([dataclasses.replace(YEAR, delete_files=99)], DEFAULTS) == []


def test_the_counts_are_per_partition_not_per_table():
    # 60 delete files and 60 small files in each of two partitions: 120 of each in the table.
    busy = dataclasses.replace(YEAR, delete_files=60, small_files=60)
    assert compaction_reasons([busy, busy], DEFAULTS) == []


def test_a_partition_with_too_many_small_files_needs_compaction():
    small = dataclasses.replace(YEAR, small_files=101)
    assert compaction_reasons([small], DEFAULTS) == [
        "1 partition with more than 100 small files to merge"
    ]
    assert compaction_reasons([dataclasses.replace(small, small_files=100)], DEFAULTS) == []


def test_a_lone_small_file_is_not_mergeable():
    one = dataclasses.replace(YEAR, small_files=1)
    assert compaction_reasons([one], dataclasses.replace(DEFAULTS, small_files=0)) == []


def test_deletes_a_rewrite_cannot_reach_do_not_count():
    # A partition with one data file: DuckDB 2.0.1's rewrite never rewrites a lone file.
    lone = PartitionFiles(
        data_files=1,
        data_rows=10,
        delete_files=150,
        deleted_rows=9,
        small_files=1,
        reachable=False,
        older_spec=False,
    )
    assert compaction_reasons([lone], DEFAULTS) == []


def test_files_of_an_older_spec_always_need_compaction():
    older = dataclasses.replace(YEAR, data_files=1, delete_files=0, deleted_rows=0, older_spec=True)
    assert compaction_reasons([older, YEAR], DEFAULTS) == ["1 data file of an older partition spec"]


def test_overrides():
    assert compaction_reasons([YEAR], dataclasses.replace(DEFAULTS, delete_files=7)) == [
        "1 partition with at least 7 delete files"
    ]
    # 20 of 36 million rows: 0.000056%.
    assert compaction_reasons([YEAR], dataclasses.replace(DEFAULTS, delete_share=5e-7)) == [
        "1 partition with at least 5e-05% of its rows deleted"
    ]
