from datetime import date

from climate import count_changes, explained
from weather import changes, station_days, station_months, valid_observations


def test_a_change_set_is_counted_as_inserts_updates_and_deletes(spark):
    schema = "k string, v double"
    current = spark.createDataFrame([("same", 1.0), ("changed", 2.0), ("gone", 3.0)], schema)
    new = spark.createDataFrame(
        [("same", 1.0), ("changed", 2.5), ("new", 4.0), ("also new", 5.0)], schema
    )
    change_set = changes(new, current, ["k"])
    assert count_changes(change_set, current, ["k"]) == {"inserted": 2, "updated": 1, "deleted": 1}
    assert count_changes(changes(current, current, ["k"]), current, ["k"]) == {
        "inserted": 0,
        "updated": 0,
        "deleted": 0,
    }


def test_explained_is_the_plan_and_prints_nothing(spark, capsys):
    raw = spark.createDataFrame(
        [("A", date(2024, 1, 1), "TMAX", 289, None, None)],
        "station_id string, obs_date date, element string, data_value long, q_flag string, "
        "_deleted_at timestamp",
    )
    plan = explained(station_months(station_days(valid_observations(raw))))
    assert plan.startswith("== Physical Plan ==")
    # A station-day, then a station-month: two groupings, each after a shuffle.
    assert plan.count("Exchange hashpartitioning") == 2
    assert capsys.readouterr().out == ""
