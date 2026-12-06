from climate import count_changes
from weather import changes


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
