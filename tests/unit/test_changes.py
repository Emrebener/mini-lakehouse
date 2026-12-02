import http.server
import threading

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


def test_a_table_with_only_key_columns_can_still_change(con):
    # A spec whose columns are all key columns has nothing to compare: rows can only come, go
    # or come back (sync_table's MERGE handles an empty `compared` the same way).
    counts = compute_changes(
        con,
        source_sql="SELECT * FROM (VALUES (1), (4), (9)) s(id)",
        target="t",
        key=KEY,
        compared=[],
        scope=None,
    )
    actions = dict(con.execute("SELECT id, _action FROM _changes").fetchall())
    assert actions == {2: "delete", 3: "delete", 4: "update", 9: "insert"}
    assert (counts.inserted, counts.updated, counts.deleted) == (1, 1, 2)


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


@pytest.fixture
def http_503():
    """A local HTTP server that answers every request with 503, as S3 does when throttling."""

    class Unavailable(http.server.BaseHTTPRequestHandler):
        def do_HEAD(self):
            self.send_error(503)

        do_GET = do_HEAD

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Unavailable)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()


@pytest.mark.parametrize("which", ["connection refused", "HTTP 503"])
def test_validate_source_lets_network_errors_through_for_a_retry(con, http_503, which):
    # Not SourceError: the asset's RetryPolicy retries these, as they are often temporary.
    url = "http://127.0.0.1:1" if which == "connection refused" else http_503
    con.execute("INSTALL httpfs; LOAD httpfs")  # CI installs it before the unit tests
    con.execute("SET http_retries = 0")  # DuckDB's own retries of a 503 take about a minute
    with pytest.raises(duckdb.IOException):
        validate_source(
            con,
            source_sql=f"SELECT * FROM read_parquet('{url}/x.parquet')",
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
