"""A smoke job: count the rows of each table named on the command line.

    ping.py <catalog.namespace.table> [<catalog.namespace.table> ...]

It proves that Spark reaches the catalog, gets vended credentials and reads the files, through
one catalog or several in one session. Result:
{"job": "ping", "spark": "<version>", "rows": {"<table>": <count>, ...}}
"""

import sys

from session import build_session, emit_result


def main(tables: list[str]) -> None:
    if not tables:
        raise SystemExit("Usage: ping.py <catalog.namespace.table> [<catalog.namespace.table> ...]")
    spark = build_session("ping")
    rows = {table: spark.table(table).count() for table in tables}
    emit_result({"job": "ping", "spark": spark.version, "rows": rows})
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
