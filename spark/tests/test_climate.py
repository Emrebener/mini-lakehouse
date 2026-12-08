from datetime import date

import pytest
from climate import DeleteGuard, count_changes, explained, read_args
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


def test_a_change_set_that_deletes_more_than_the_share_is_refused():
    guard = DeleteGuard(max_share=0.05)
    guard.check("lake.climate.station_month", deleted=1, rows=20)  # 5%: not more than the share
    guard.check("lake.climate.station_month", deleted=0, rows=0)  # an empty table
    with pytest.raises(SystemExit) as err:
        guard.check("lake.climate.station_month", deleted=2, rows=20)
    message = str(err.value)
    assert message.startswith(
        "Refused: lake.climate.station_month: 2 of 20 rows would be deleted (guard: 5%). "
        "Nothing was written to it or to a later table."
    )
    assert "--allow-mass-delete" in message


def test_the_override_lets_any_delete_through():
    DeleteGuard(max_share=0.05, allow=True).check("lake.climate.station_month", deleted=20, rows=20)


def test_the_runner_passes_the_share_and_the_override():
    period = ["--normal-first", "1991", "--normal-last", "2020"]
    args = read_args([*period, "--max-delete-share", "0.05"])
    assert (args.max_delete_share, args.allow_mass_delete) == (0.05, False)
    assert read_args(
        [*period, "--max-delete-share", "0.05", "--allow-mass-delete"]
    ).allow_mass_delete
