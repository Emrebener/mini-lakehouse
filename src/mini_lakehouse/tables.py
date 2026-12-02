"""The RAW table definitions (spec 6.4) and how they are created."""

from dataclasses import dataclass

import duckdb

# The sync's own columns, added after the source columns.
STAMP_COLUMNS = ("_loaded_at", "_updated_at", "_deleted_at")


@dataclass(frozen=True)
class TableSpec:
    name: str  # fully qualified: catalog.schema.table
    columns: tuple[tuple[str, str], ...]  # (name, DuckDB type) of the source columns
    key: tuple[str, ...]
    partitioned_by: str | None = None

    @property
    def compared(self) -> tuple[str, ...]:
        """Every source column that is not part of the key."""
        return tuple(name for name, _ in self.columns if name not in self.key)


GHCN_DAILY = TableSpec(
    name="lake.raw.ghcn_daily",
    columns=(
        ("station_id", "VARCHAR"),
        ("obs_date", "DATE"),
        ("element", "VARCHAR"),
        ("data_value", "BIGINT"),
        ("m_flag", "VARCHAR"),
        ("q_flag", "VARCHAR"),
        ("s_flag", "VARCHAR"),
        ("obs_time", "VARCHAR"),
    ),
    key=("station_id", "obs_date", "element"),
    partitioned_by="year(obs_date)",
)

GHCN_STATIONS = TableSpec(
    name="lake.raw.ghcn_stations",
    columns=(
        ("station_id", "VARCHAR"),
        ("latitude", "DOUBLE"),
        ("longitude", "DOUBLE"),
        ("elevation", "DOUBLE"),
        ("state", "VARCHAR"),
        ("name", "VARCHAR"),
        ("gsn_flag", "VARCHAR"),
        ("hcn_crn_flag", "VARCHAR"),
        ("wmo_id", "VARCHAR"),
    ),
    key=("station_id",),
)

GHCN_COUNTRIES = TableSpec(
    name="lake.raw.ghcn_countries",
    columns=(("code", "VARCHAR"), ("name", "VARCHAR")),
    key=("code",),
)

GHCN_STATES = TableSpec(
    name="lake.raw.ghcn_states",
    columns=(("code", "VARCHAR"), ("name", "VARCHAR")),
    key=("code",),
)

GHCN_ELEMENTS = TableSpec(
    name="lake.raw.ghcn_elements",
    columns=(
        ("element", "VARCHAR"),
        ("description", "VARCHAR"),
        ("unit", "VARCHAR"),
        ("scale", "DOUBLE"),
    ),
    key=("element",),
)


def ensure_table(con: duckdb.DuckDBPyConnection, spec: TableSpec) -> None:
    """Create the schema and the table if they do not exist yet."""
    catalog, schema, _ = spec.name.split(".")
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
    columns = [f'"{name}" {sql_type}' for name, sql_type in spec.columns]
    columns += [f"{name} TIMESTAMPTZ" for name in STAMP_COLUMNS]
    partitioning = f" PARTITIONED BY ({spec.partitioned_by})" if spec.partitioned_by else ""
    con.execute(f"CREATE TABLE IF NOT EXISTS {spec.name} ({', '.join(columns)}){partitioning}")
