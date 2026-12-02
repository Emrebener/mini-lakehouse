import dataclasses

import duckdb
import pytest

from mini_lakehouse.lakehouse import LakehouseUnavailable, connect, latest_snapshot_id

pytestmark = pytest.mark.integration


def vended_probe(con, table_a: str, table_b: str):
    """Use the credentials vended for table_a on a second, catalog-free connection.

    Returns (probe connection, a data file of table_a, a data file of table_b).
    """
    config = con.execute(f"SELECT config FROM iceberg_load_table_response({table_a})").fetchone()[0]
    file_a = con.execute(f"SELECT file_path FROM iceberg_files({table_a}) LIMIT 1").fetchone()[0]
    file_b = con.execute(f"SELECT file_path FROM iceberg_files({table_b}) LIMIT 1").fetchone()[0]
    probe = duckdb.connect()
    probe.execute("INSTALL httpfs; LOAD httpfs;")
    probe.execute(f"""
        CREATE SECRET vended (
            TYPE s3,
            KEY_ID '{config["s3.access-key-id"]}',
            SECRET '{config["s3.secret-access-key"]}',
            SESSION_TOKEN '{config["s3.session-token"]}',
            ENDPOINT 'seaweedfs.localhost:8333',
            URL_STYLE 'path',
            USE_SSL false,
            REGION 'local'
        )
    """)
    return probe, file_a, file_b


def test_round_trip(con):
    con.execute("CREATE SCHEMA IF NOT EXISTS lake.t3")
    con.execute("CREATE TABLE lake.t3.a (id INTEGER)")
    assert latest_snapshot_id(con, "lake.t3.a") is None
    con.execute("INSERT INTO lake.t3.a VALUES (1), (2)")
    assert con.execute("SELECT count(*) FROM lake.t3.a").fetchone() == (2,)
    assert isinstance(latest_snapshot_id(con, "lake.t3.a"), int)


def test_credentials_are_scoped_to_one_table(con):
    con.execute("CREATE SCHEMA IF NOT EXISTS lake.t3")
    for name in ("scope_a", "scope_b"):
        con.execute(f"CREATE TABLE lake.t3.{name} AS SELECT 1 AS x")
    probe, file_a, file_b = vended_probe(con, "lake.t3.scope_a", "lake.t3.scope_b")
    assert probe.execute(f"SELECT count(*) FROM read_parquet('{file_a}')").fetchone() == (1,)
    with pytest.raises(duckdb.Error, match="403|AccessDenied|Forbidden"):
        probe.execute(f"SELECT count(*) FROM read_parquet('{file_b}')").fetchone()
    # Positive control: the same credentials can write into table A's folder, so the
    # denial below is about scope, not about read-only credentials.
    dir_a = file_a.rsplit("/", 1)[0]
    probe.execute(f"COPY (SELECT 1) TO '{dir_a}/probe_control.parquet' (FORMAT parquet)")
    with pytest.raises(duckdb.Error, match="403|AccessDenied|Forbidden"):
        probe.execute(f"COPY (SELECT 1) TO '{file_b.rsplit('/', 1)[0]}/x.parquet' (FORMAT parquet)")


def test_unreachable_catalog_names_the_uri(test_settings):
    broken = dataclasses.replace(test_settings, catalog_uri="http://127.0.0.1:1/catalog")
    with pytest.raises(LakehouseUnavailable) as err:
        connect(broken)
    assert "http://127.0.0.1:1/catalog" in str(err.value) and "make up" in str(err.value)


def test_unknown_warehouse_is_not_reported_as_services_down(test_settings):
    wrong = dataclasses.replace(test_settings, warehouse="no_such_warehouse")
    with pytest.raises(duckdb.Error) as err:
        connect(wrong)
    assert not isinstance(err.value, LakehouseUnavailable)
    assert "make up" not in str(err.value)
