import duckdb
import pytest

from mini_lakehouse.changes import Changes, SourceError, compute_changes, validate_source

KEY, COMPARED = ["id"], ["v", "flag"]


@pytest.fixture
def con():
    c = duckdb.connect()
    c.execute("CREATE TABLE t (id INTEGER, v INTEGER, flag VARCHAR, _deleted_at TIMESTAMPTZ)")
    c.execute(
        "INSERT INTO t VALUES (1, 10, NULL, NULL), (2, 20, 'a', NULL), "
        "(3, 30, NULL, NULL), (4, 40, NULL, now())"
    )
    return c


def changes(con, source_sql, scope=None):
    counts = compute_changes(
        con, source_sql=source_sql, target="t", key=KEY, compared=COMPARED, scope=scope
    )
    return counts, dict(con.execute("SELECT id, _action FROM _changes").fetchall())


def test_new_changed_unchanged_removed_restored(con):
    counts, actions = changes(
        con,
        "SELECT * FROM (VALUES (1, 10, NULL), (2, 21, 'a'), (4, 40, NULL), (9, 90, NULL)) "
        "s(id, v, flag)",
    )
    assert actions == {2: "update", 4: "update", 9: "insert", 3: "delete"}  # 1 is unchanged
    assert counts == Changes(inserted=1, updated=2, deleted=1, source_rows=4, live_rows=3)


def test_null_to_value_is_a_change_and_null_to_null_is_not(con):
    _, actions = changes(
        con, "SELECT * FROM (VALUES (1, 10, 'x'), (2, 20, 'a'), (3, 30, NULL)) s(id, v, flag)"
    )
    assert actions == {1: "update"}


def test_identical_source_gives_no_changes(con):
    counts, actions = changes(con, "SELECT id, v, flag FROM t WHERE _deleted_at IS NULL")
    assert actions == {} and (counts.inserted, counts.updated, counts.deleted) == (0, 0, 0)


def test_scope_limits_what_can_be_deleted(con):
    _, actions = changes(
        con, "SELECT * FROM (VALUES (1, 10, NULL)) s(id, v, flag)", scope="id <= 2"
    )
    assert actions == {2: "delete"}  # 3 is outside the scope and untouched


def test_scope_with_a_top_level_or_still_counts_only_live_rows(con):
    counts, _ = changes(
        con, "SELECT * FROM (VALUES (1, 10, NULL)) s(id, v, flag)", scope="id = 4 OR id = 1"
    )
    assert counts.live_rows == 1  # row 4 is marked deleted


def test_running_twice_replaces_the_changes_table(con):
    source = "SELECT * FROM (VALUES (9, 90, NULL)) s(id, v, flag)"
    changes(con, source)
    counts, _ = changes(con, source)
    assert counts.inserted == 1


@pytest.mark.parametrize(
    "source_sql, scope, fragment",
    [
        ("SELECT * FROM read_parquet('/no/such/YEAR=2031/*/*.parquet')", None, "2031"),
        ("SELECT * FROM (VALUES (1, 1, NULL), (5, 1, NULL)) s(id, v, flag)", "id <= 2", "outside"),
        ("SELECT * FROM (VALUES (1, 1, NULL), (1, 2, NULL)) s(id, v, flag)", None, "duplicate"),
        ("SELECT * FROM (VALUES (1, 1, NULL)) s(id, v, flag) WHERE false", None, "empty"),
        ("SELECT 1 AS wrong", None, "id"),
        ("SELECT * FROM (VALUES (1, 1, NULL), (NULL, 1, NULL)) s(id, v, flag)", None, "null"),
    ],
)
def test_validate_source_rejects(con, source_sql, scope, fragment):
    with pytest.raises(SourceError) as err:
        validate_source(con, source_sql=source_sql, key=KEY, scope=scope, label="year 2031")
    assert fragment in str(err.value) and "year 2031" in str(err.value)


def test_validate_source_rejects_an_unreadable_file(con, tmp_path):
    (tmp_path / "bad.parquet").write_text("not parquet")
    with pytest.raises(SourceError, match="year 2031"):
        validate_source(
            con,
            source_sql=f"SELECT * FROM read_parquet('{tmp_path}/bad.parquet')",
            key=KEY,
            scope=None,
            label="year 2031",
        )


def test_validate_source_lets_programming_errors_surface(con):
    with pytest.raises(duckdb.Error):
        validate_source(con, source_sql="SELECT 1 AS id", key=KEY, scope="nope = 1", label="x")


def test_validate_source_returns_the_row_count(con):
    source_sql = "SELECT 1 AS id UNION ALL SELECT 2"
    assert validate_source(con, source_sql=source_sql, key=KEY, scope=None, label="x") == 2
