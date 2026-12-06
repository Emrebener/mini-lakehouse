from datetime import datetime

from audit import files_only_expired, snapshots_to_expire

T = lambda day: datetime(2026, 12, day)


def snaps(spark, *rows):
    return spark.createDataFrame(list(rows), "snapshot_id long, committed_at timestamp")


def ids(df):
    return sorted(r[0] for r in df.collect())


def test_old_snapshots_expire_but_never_the_newest_keep(spark):
    s = snaps(spark, (1, T(1)), (2, T(2)), (3, T(3)), (4, T(10)))
    assert ids(snapshots_to_expire(s, cutoff=T(9), keep=1)) == [1, 2, 3]
    assert ids(snapshots_to_expire(s, cutoff=T(9), keep=3)) == [1]
    assert ids(snapshots_to_expire(s, cutoff=T(9), keep=5)) == []


def test_a_recent_snapshot_stays_whatever_keep_says(spark):
    s = snaps(spark, (1, T(1)), (2, T(8)), (3, T(9)))
    assert ids(snapshots_to_expire(s, cutoff=T(5), keep=1)) == [1]


def test_a_snapshot_committed_at_the_cutoff_stays(spark):
    s = snaps(spark, (1, T(1)), (2, T(9)), (3, T(10)))
    assert ids(snapshots_to_expire(s, cutoff=T(9), keep=1)) == [1]


def test_the_current_snapshot_never_expires(spark):
    assert ids(snapshots_to_expire(snaps(spark, (1, T(1))), cutoff=T(9), keep=0)) == []


def test_a_table_with_no_snapshot_has_nothing_to_expire(spark):
    assert ids(snapshots_to_expire(snaps(spark), cutoff=T(9), keep=1)) == []


def test_only_files_that_no_kept_snapshot_references_are_freed(spark):
    # "a" is in expiring snapshot 1 and in kept snapshot 3, so it is not freed.
    files = spark.createDataFrame(
        [
            (1, "a", 0, 100),
            (1, "b", 0, 200),
            (2, "b", 0, 200),
            (2, "d1", 1, 10),
            (3, "a", 0, 100),
            (3, "c", 0, 300),
        ],
        "snapshot_id long, file_path string, content int, file_size_in_bytes long",
    )
    expire = spark.createDataFrame([(1,), (2,)], "snapshot_id long")
    assert sorted(tuple(r) for r in files_only_expired(files, expire).collect()) == [
        ("b", 0, 200),
        ("d1", 1, 10),
    ]
    none = spark.createDataFrame([], "snapshot_id long")
    assert files_only_expired(files, none).count() == 0
