from datetime import date, datetime
from decimal import Decimal

from pytest import approx
from weather import changes, station_days, station_months, station_normals, valid_observations

A, B = "ACW00011604", "AE000041196"
RAW = "station_id string, obs_date date, element string, data_value long, q_flag string, _deleted_at timestamp"


def raw(spark, *rows):
    return spark.createDataFrame(
        [(s, date.fromisoformat(d), e, v, q, x) for s, d, e, v, q, x in rows], RAW
    )


BASE_ROWS = [
    (A, "2024-01-01", "TMAX", 289, None, None),
    (A, "2024-01-01", "TMIN", 233, None, None),
    (A, "2024-01-01", "PRCP", 12, None, None),
    (A, "2024-01-02", "TMAX", 291, None, None),
    (B, "2024-01-01", "TMAX", 250, None, None),
    (B, "2024-01-01", "TMIN", 999, "G", None),
    (A, "2025-01-01", "TMAX", 300, None, None),
    (B, "2025-01-01", "PRCP", 0, None, None),
    (B, "2025-01-01", "SNOW", 5, None, None),
    (B, "2025-01-02", "TAVG", 200, None, None),
]


def test_valid_observations_drop_flagged_withdrawn_and_other_elements(spark):
    rows = BASE_ROWS + [(A, "2024-01-03", "TMAX", 1, None, datetime(2026, 1, 1))]
    kept = valid_observations(raw(spark, *rows))
    assert kept.count() == 8  # not B's flagged TMIN, the TAVG, the withdrawn row


def test_station_days_match_the_daily_fact(spark):
    days = station_days(valid_observations(raw(spark, *BASE_ROWS)))
    got = sorted(
        (r.station_id, r.obs_date.isoformat(), r.tmax_c, r.tmin_c, r.prcp_mm, r.snow_mm)
        for r in days.collect()
    )
    D = Decimal
    assert got == [
        (A, "2024-01-01", D("28.9"), D("23.3"), D("1.2"), None),
        (A, "2024-01-02", D("29.1"), None, None, None),
        (A, "2025-01-01", D("30.0"), None, None, None),
        (B, "2024-01-01", D("25.0"), None, None, None),
        (B, "2025-01-01", None, None, D("0.0"), 5),
    ]


def test_a_day_with_only_snow_depth_is_still_a_station_day(spark):
    days = station_days(valid_observations(raw(spark, (A, "2024-02-01", "SNWD", 30, None, None))))
    assert [(r.tmax_c, r.snow_mm) for r in days.collect()] == [(None, None)]


def test_station_months_match_the_month_fact(spark):
    months = station_months(station_days(valid_observations(raw(spark, *BASE_ROWS))))
    row = months.where(f"station_id = '{A}' and month_start = date '2024-01-01'").first()
    assert (row.avg_tmax_c, row.avg_tmin_c, row.total_prcp_mm, row.days_with_tmax) == approx(
        (29.0, 23.3, 1.2, 2)
    )
    snow = months.where(f"station_id = '{B}' and month_start = date '2025-01-01'").first()
    assert (snow.total_snow_mm, snow.days_with_snow) == (5, 1)
    assert months.count() == 4


def test_a_month_without_a_measure_has_a_null_average_and_a_zero_count(spark):
    months = station_months(station_days(valid_observations(raw(spark, *BASE_ROWS))))
    row = months.where(f"station_id = '{B}' and month_start = date '2025-01-01'").first()
    assert row.avg_tmax_c is None and row.days_with_tmax == 0 and row.avg_tmin_c is None


def test_normals_average_each_calendar_month_over_the_period(spark):
    months = spark.createDataFrame(
        [
            (A, date(2024, 1, 1), 10.0, None, 5.0),
            (A, date(2025, 1, 1), 20.0, 2.0, 7.0),
            (A, date(2026, 1, 1), 99.0, 9.0, 9.0),
            (A, date(2025, 2, 1), 4.0, 1.0, 0.0),
        ],
        "station_id string, month_start date, avg_tmax_c double, avg_tmin_c double, total_prcp_mm double",
    )
    got = {r.month: r for r in station_normals(months, 2024, 2025).collect()}
    jan = got[1]
    assert (jan.normal_tmax_c, jan.normal_tmin_c, jan.normal_prcp_mm) == approx((15.0, 2.0, 6.0))
    assert (jan.years_with_tmax, jan.years_with_tmin, jan.years_with_prcp) == (2, 1, 2)
    assert got[2].years_with_tmax == 1 and len(got) == 2  # 2026 is outside the period


def test_changes_are_the_new_the_changed_and_the_gone(spark):
    schema = "k string, v double"
    current = spark.createDataFrame(
        [("same", 1.0), ("changed", 2.0), ("gone", 3.0), ("null", None)], schema
    )
    new = spark.createDataFrame(
        [("same", 1.0), ("changed", 2.5), ("new", 4.0), ("null", None)], schema
    )
    got = sorted((r.k, r.v, r._gone) for r in changes(new, current, ["k"]).collect())
    assert got == [("changed", 2.5, False), ("gone", None, True), ("new", 4.0, False)]
    assert changes(current, current, ["k"]).count() == 0


# The tests below add cases the ones above leave open: first what fct_daily_weather.sql and
# fct_station_month.sql decide (a wrong guess would make the job's months differ from dbt's), then
# the column types, and the rules of the normals and of the change set.

MONTHS = "station_id string, month_start date, avg_tmax_c double, avg_tmin_c double, total_prcp_mm double"


def test_a_withdrawn_or_flagged_observation_never_counts(spark):
    rows = [
        (A, "2024-03-01", "TMAX", 100, None, datetime(2026, 1, 1)),  # withdrawn, alone: no day
        (A, "2024-03-02", "TMAX", 200, "X", None),  # flagged, alone: no day
        (A, "2024-03-03", "TMAX", 300, None, datetime(2026, 1, 1)),  # withdrawn, beside a TMIN
        (A, "2024-03-03", "TMIN", 50, None, None),
    ]
    days = station_days(valid_observations(raw(spark, *rows)))
    assert [(r.obs_date, r.tmax_c, r.tmin_c) for r in days.collect()] == [
        (date(2024, 3, 3), None, Decimal("5.0"))
    ]
    month = station_months(days).first()
    assert (month.avg_tmax_c, month.days_with_tmax, month.avg_tmin_c) == (None, 0, 5.0)


def test_a_month_without_precipitation_or_snow_has_null_totals_not_zero(spark):
    # dbt's sum() over no values is NULL; A's January 2025 has only a TMAX.
    months = station_months(station_days(valid_observations(raw(spark, *BASE_ROWS))))
    row = months.where(f"station_id = '{A}' and month_start = date '2025-01-01'").first()
    assert (row.total_prcp_mm, row.days_with_prcp) == (None, 0)
    assert (row.total_snow_mm, row.days_with_snow) == (None, 0)


def test_snow_depth_only_makes_the_day_and_its_month_exist(spark):
    rows = [(A, "2024-02-01", "SNWD", 30, None, None), (A, "2024-02-02", "SNWD", 40, None, None)]
    days = station_days(valid_observations(raw(spark, *rows)))
    assert days.columns == ["station_id", "obs_date", "tmax_c", "tmin_c", "prcp_mm", "snow_mm"]
    (month,) = station_months(days).collect()
    assert month.asDict() == {
        "station_id": A,
        "month_start": date(2024, 2, 1),
        "avg_tmax_c": None,
        "avg_tmin_c": None,
        "total_prcp_mm": None,
        "total_snow_mm": None,
        "days_with_tmax": 0,
        "days_with_tmin": 0,
        "days_with_prcp": 0,
        "days_with_snow": 0,
    }


def test_monthly_figures_are_summed_as_exact_decimals(spark):
    rows = [
        (A, "2024-04-01", "TMAX", 100, None, None),
        (A, "2024-04-02", "TMAX", 100, None, None),
        (A, "2024-04-03", "TMAX", 101, None, None),
        (A, "2024-04-01", "PRCP", 1, None, None),
        (A, "2024-04-02", "PRCP", 2, None, None),
    ]
    month = station_months(station_days(valid_observations(raw(spark, *rows)))).first()
    assert month.total_prcp_mm == 0.3  # as doubles, 0.1 + 0.2 is 0.30000000000000004
    # The decimal sum as a double, divided by the count: what DuckDB's avg() gives for these days.
    # Spark's own avg() of a decimal would round to five places (10.03333).
    assert month.avg_tmax_c == approx(30.1 / 3, rel=1e-12)


def test_the_results_have_the_tables_column_types(spark):
    days = station_days(valid_observations(raw(spark, *BASE_ROWS)))
    tenths = "decimal(18,1)"
    assert days.dtypes == [
        ("station_id", "string"),
        ("obs_date", "date"),
        ("tmax_c", tenths),
        ("tmin_c", tenths),
        ("prcp_mm", tenths),
        ("snow_mm", "int"),
    ]
    months = station_months(days)
    assert months.dtypes == [
        ("station_id", "string"),
        ("month_start", "date"),
        ("avg_tmax_c", "double"),
        ("avg_tmin_c", "double"),
        ("total_prcp_mm", "double"),
        ("total_snow_mm", "int"),
        ("days_with_tmax", "int"),
        ("days_with_tmin", "int"),
        ("days_with_prcp", "int"),
        ("days_with_snow", "int"),
    ]
    assert station_normals(months, 2024, 2025).dtypes == [
        ("station_id", "string"),
        ("month", "int"),
        ("normal_tmax_c", "double"),
        ("normal_tmin_c", "double"),
        ("normal_prcp_mm", "double"),
        ("years_with_tmax", "int"),
        ("years_with_tmin", "int"),
        ("years_with_prcp", "int"),
    ]


def test_normals_leave_out_the_years_before_the_period(spark):
    months = spark.createDataFrame(
        [(A, date(2023, 1, 1), 50.0, 5.0, 5.0), (A, date(2024, 1, 1), 10.0, 1.0, 1.0)], MONTHS
    )
    (jan,) = station_normals(months, 2024, 2025).collect()
    assert (jan.normal_tmax_c, jan.years_with_tmax) == (10.0, 1)


def test_normals_do_not_depend_on_the_order_the_months_arrive_in(spark):
    # Added as doubles, 0.1, 0.2 and 0.3 make 0.6000000000000001 in this order and 0.6 in the
    # reverse one: an unchanged rerun that read the months in another order would see a change.
    rows = [(A, date(year, 1, 1), v, v, v) for year, v in ((2021, 0.1), (2022, 0.2), (2023, 0.3))]
    one = station_normals(spark.createDataFrame(rows, MONTHS), 2021, 2023).first()
    other = station_normals(spark.createDataFrame(rows[::-1], MONTHS), 2021, 2023).first()
    assert tuple(one) == tuple(other)


def test_changes_compare_columns_by_name_not_position(spark):
    new = spark.createDataFrame([("k1", 1.0, 2.0)], "k string, a double, b double")
    current = spark.createDataFrame([("k1", 2.0, 1.0)], "k string, b double, a double")
    assert changes(new, current, ["k"]).count() == 0
