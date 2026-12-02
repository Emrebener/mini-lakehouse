"""GhcnSource: SQL over NOAA's GHCN-Daily files. It builds SQL text and touches nothing itself."""

from dataclasses import dataclass

from mini_lakehouse.settings import REPO_ROOT

FIRST_YEAR = 1750  # the first year in NOAA's yearly files, and the first partition
ELEMENTS_CSV = REPO_ROOT / "reference" / "ghcn_elements.csv"
STATIONS_FILE = "ghcnd-stations.txt"
COUNTRIES_FILE = "ghcnd-countries.txt"
STATES_FILE = "ghcnd-states.txt"


def files_sql(pattern: str) -> str:
    """The number and total size in bytes of the files matching `pattern`; (0, 0) if none match.

    Only `size` is selected, so no file is read. Over S3 a glob costs one listing request per
    1,000 keys and no HEAD, and a single file one HEAD (seen in DuckDB's HTTP log, 2026-12-02).
    """
    return f"SELECT count(*) AS files, coalesce(sum(size), 0) AS bytes FROM read_blob('{pattern}')"


def _fixed(col: str, start: int, end: int) -> str:
    """Text of a fixed-width field (1-based, inclusive), trimmed, blank as NULL."""
    return f"NULLIF(trim(substr({col}, {start}, {end - start + 1})), '')"


@dataclass(frozen=True)
class GhcnSource:
    root: str

    def year_glob(self, year: int) -> str:
        return f"{self.root}/parquet/by_year/YEAR={year}/*/*.parquet"

    def year_files_sql(self, year: int) -> str:
        return files_sql(self.year_glob(year))

    def published_years_sql(self) -> str:
        """The years with at least one Parquet file. Only file names are needed: over S3 this is
        one listing of the by_year/ prefix, and no file is read."""
        return (
            "SELECT DISTINCT CAST(regexp_extract(file, '/YEAR=([0-9]+)/', 1) AS INTEGER) AS year "
            f"FROM glob('{self.root}/parquet/by_year/*/*/*.parquet') ORDER BY year"
        )

    def reference_files_sql(self, name: str) -> str:
        return files_sql(f"{self.root}/{name}")

    def year_scope(self, year: int) -> str:
        return f"obs_date BETWEEN DATE '{year}-01-01' AND DATE '{year}-12-31'"

    def observations_sql(self, year: int) -> str:
        return f"""
            SELECT
                "ID" AS station_id,
                strptime("DATE", '%Y%m%d')::DATE AS obs_date,
                "ELEMENT" AS element,
                "DATA_VALUE"::BIGINT AS data_value,
                "M_FLAG" AS m_flag,
                "Q_FLAG" AS q_flag,
                "S_FLAG" AS s_flag,
                "OBS_TIME" AS obs_time
            FROM read_parquet('{self.year_glob(year)}', hive_partitioning = true)
        """

    def _lines(self, name: str) -> str:
        # One text column per line: a delimiter and quote that never occur in the files.
        return (
            f"read_csv('{self.root}/{name}', header = false, columns = {{'line': 'VARCHAR'}}, "
            "delim = '\\x01', quote = '', escape = '', strict_mode = false)"
        )

    def stations_sql(self) -> str:
        return f"""
            SELECT
                {_fixed("line", 1, 11)} AS station_id,
                {_fixed("line", 13, 20)}::DOUBLE AS latitude,
                {_fixed("line", 22, 30)}::DOUBLE AS longitude,
                {_fixed("line", 32, 37)}::DOUBLE AS elevation,
                {_fixed("line", 39, 40)} AS state,
                {_fixed("line", 42, 71)} AS name,
                {_fixed("line", 73, 75)} AS gsn_flag,
                {_fixed("line", 77, 79)} AS hcn_crn_flag,
                {_fixed("line", 81, 85)} AS wmo_id
            FROM {self._lines(STATIONS_FILE)}
        """

    def countries_sql(self) -> str:
        return f"""
            SELECT {_fixed("line", 1, 2)} AS code, {_fixed("line", 4, 64)} AS name
            FROM {self._lines(COUNTRIES_FILE)}
        """

    def states_sql(self) -> str:
        return f"""
            SELECT {_fixed("line", 1, 2)} AS code, {_fixed("line", 4, 50)} AS name
            FROM {self._lines(STATES_FILE)}
        """


def elements_sql() -> str:
    """The element codes, units and scales (from NOAA's readme), read from the committed CSV."""
    return (
        "SELECT element, description, unit, scale "
        f"FROM read_csv('{ELEMENTS_CSV}', header = true, columns = {{'element': 'VARCHAR', "
        "'description': 'VARCHAR', 'unit': 'VARCHAR', 'scale': 'DOUBLE'})"
    )


def elements_files_sql() -> str:
    return files_sql(str(ELEMENTS_CSV))
