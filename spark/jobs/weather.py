"""The climate job's rules: which observations count, a station-day, a station-month, a
station's normals, and what a write must change.

The first three are the dbt path's rules, written once more for Spark, so that the job's months
equal dbt's `fct_station_month`; each docstring names the dbt model it follows. Pure functions
on DataFrames, with no catalog: the job passes in RAW's rows, and the tests a few rows of their
own.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# The elements a station-day is built from (fct_daily_weather.sql). SNWD, snow depth, is in no
# result: it only makes a day exist.
ELEMENTS = ("TMAX", "TMIN", "PRCP", "SNOW", "SNWD")


def valid_observations(raw: DataFrame) -> DataFrame:
    """An observation counts when NOAA has not withdrawn it (`_deleted_at` is null), it passed
    NOAA's quality check (`q_flag` is null), and its element is one of ELEMENTS: the `counts`
    rule of fct_daily_weather.sql."""
    return raw.where(
        F.col("_deleted_at").isNull() & F.col("q_flag").isNull() & F.col("element").isin(*ELEMENTS)
    )


def value_of(element: str) -> Column:
    """A station-day's value of one element, or NULL when the day has none. RAW holds at most one
    row per station, day and element, so max() only picks that row out, as in fct_daily_weather."""
    return F.max(F.when(F.col("element") == element, F.col("data_value")))


def tenths(value: Column) -> Column:
    """NOAA's tenths (of a degree, of a millimetre) divided by ten, as an exact decimal with one
    place: fct_daily_weather divides by ten and fct_station_month casts the result to
    decimal(18, 1). The division gives a double; rounding it to one place gives back the exact
    tenths."""
    return (value / 10).cast("decimal(18,1)")


def station_days(obs: DataFrame) -> DataFrame:
    """One row per station and day that has at least one valid observation, as in
    fct_daily_weather.sql: TMAX, TMIN and PRCP in degrees and mm, SNOW in mm as NOAA gives it.
    `obs` holds valid observations only. SNWD makes the day exist, but no column holds it."""
    return obs.groupBy("station_id", "obs_date").agg(
        tenths(value_of("TMAX")).alias("tmax_c"),
        tenths(value_of("TMIN")).alias("tmin_c"),
        tenths(value_of("PRCP")).alias("prcp_mm"),
        value_of("SNOW").cast("int").alias("snow_mm"),
    )


def average(values: Column) -> Column:
    """The mean of the values that are not NULL: their exact decimal sum, as a double, divided by
    how many there are. NULL when there are none, because the sum is then NULL."""
    return F.sum(values).cast("double") / F.count(values)


def station_months(days: DataFrame) -> DataFrame:
    """One row per station and month that has a station-day, as in fct_station_month.sql: the
    mean of each temperature, the precipitation and snowfall totals, and how many days had each.
    A month with no value of a measure has a NULL mean or total and a count of 0.

    The sums run on station_days' exact decimals, as in fct_station_month.sql and for the reason
    its comment gives: a sum of doubles depends on the order the rows are added in, so an
    unchanged rerun would get different last digits and find rows to rewrite. A sum of decimals
    is the same in any order, so every run gives identical doubles. The counts and the snow total
    are int, as dbt-oss stores them (fct_station_month.sql's comment on total_snow_mm).
    """
    month_start = F.trunc("obs_date", "month").alias("month_start")
    return days.groupBy("station_id", month_start).agg(
        average(F.col("tmax_c")).alias("avg_tmax_c"),
        average(F.col("tmin_c")).alias("avg_tmin_c"),
        F.sum("prcp_mm").cast("double").alias("total_prcp_mm"),
        F.sum("snow_mm").cast("int").alias("total_snow_mm"),
        F.count("tmax_c").cast("int").alias("days_with_tmax"),
        F.count("tmin_c").cast("int").alias("days_with_tmin"),
        F.count("prcp_mm").cast("int").alias("days_with_prcp"),
        F.count("snow_mm").cast("int").alias("days_with_snow"),
    )


def exact(figure: str) -> Column:
    """A monthly figure, a double, as a decimal with nine places, far finer than the data's
    tenths: a sum of decimals is exact, so it is the same in any order. 38 digits is Spark's
    widest decimal, so the sum has room."""
    return F.col(figure).cast("decimal(38,9)")


def station_normals(months: DataFrame, first_year: int, last_year: int) -> DataFrame:
    """One row per station and calendar month (1 to 12): the mean over the years first_year to
    last_year of that month's average temperatures and precipitation total, and how many of
    those years had each. No minimum number of years is applied: a reader filters on the counts.

    Each mean is an exact decimal sum divided by the count, as in station_months and for the
    same reason: in whatever order Spark reads the months, a rerun gets identical doubles, and an
    unchanged rerun finds nothing to rewrite.
    """
    in_period = months.where(F.year("month_start").between(first_year, last_year))
    month = F.month("month_start").alias("month")
    return in_period.groupBy("station_id", month).agg(
        average(exact("avg_tmax_c")).alias("normal_tmax_c"),
        average(exact("avg_tmin_c")).alias("normal_tmin_c"),
        average(exact("total_prcp_mm")).alias("normal_prcp_mm"),
        F.count("avg_tmax_c").cast("int").alias("years_with_tmax"),
        F.count("avg_tmin_c").cast("int").alias("years_with_tmin"),
        F.count("total_prcp_mm").cast("int").alias("years_with_prcp"),
    )


def changes(new: DataFrame, current: DataFrame, keys: list[str]) -> DataFrame:
    """What a write must change so that the table, holding `current`, holds `new`: the rows of
    `new` that `current` does not hold exactly, in every column (new or changed, `_gone` false),
    and one row per key that only `current` holds (gone, `_gone` true, every other column NULL).

    subtract() is SQL's EXCEPT: it compares whole rows, and two NULLs count as equal, so an
    unchanged row with a NULL in it is not a change. With nothing changed, the result is empty.
    """
    # EXCEPT matches columns by position, so current's columns are put in new's order first.
    new_or_changed = new.subtract(current.select(*new.columns)).withColumn("_gone", F.lit(False))
    gone = current.join(new, keys, "left_anti").select(*keys).withColumn("_gone", F.lit(True))
    # A gone row has only its keys: the union fills its other columns with NULL.
    return new_or_changed.unionByName(gone, allowMissingColumns=True)
