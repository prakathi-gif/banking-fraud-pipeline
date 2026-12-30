import pytest
from conftest import load_functions
from pyspark.sql import functions as F

GOOD = {
    "trans_num": "t1", "trans_date_trans_time": "2019-01-01 23:10:00", "cc_num": "4111111111111111",
    "amt": "25.50", "merchant": "fraud_Smith, Jones and Co", "category": "misc_net",
    "first": "Asha", "last": "Example", "street": "1 Test Road", "dob": "1990-05-17",
    "city": "Testville", "state": "TX", "lat": "30.0", "long": "-97.0",
    "merch_lat": "31.0", "merch_long": "-97.0", "is_fraud": "0", "source_file": "card_test.csv",
}


@pytest.fixture(scope="module")
def silver():
    return load_functions("06_silver.py", ["blank", "add_checks", "clean_and_mask", "find_conflicts"])


def make(spark, **changes):
    row = {**GOOD, **changes}
    return spark.range(1).select(
        *[F.lit(value).cast("string").alias(name) for name, value in row.items()],
        F.current_timestamp().alias("file_arrived_at"),
    )


@pytest.mark.parametrize("changes, reason", [
    ({}, ""),
    ({"cc_num": None}, "missing_card"),
    ({"cc_num": "  "}, "missing_card"),
    ({"cc_num": "1234"}, "invalid_card"),
    ({"amt": None}, "missing_amount"),
    ({"amt": "abc"}, "invalid_amount"),
    ({"amt": "-25.50"}, "negative_amount"),
    ({"amt": "0"}, "zero_amount"),
    ({"trans_date_trans_time": "not a date"}, "invalid_time"),
    ({"trans_date_trans_time": "2099-01-01 10:00:00"}, "implausible_time"),
    ({"trans_num": None}, "missing_trans_num"),
    ({"merchant": None}, "missing_merchant_or_category"),
    ({"cc_num": None, "amt": "-1"}, "missing_card, negative_amount"),
])
def test_each_problem_gets_the_right_reason(spark, silver, changes, reason):
    assert silver["add_checks"](make(spark, **changes)).first()["reason"] == reason


def test_personal_data_is_masked(spark, silver):
    df = silver["clean_and_mask"](silver["add_checks"](make(spark)))
    row = df.first().asDict()
    assert not {"cc_num", "first", "last", "street", "dob", "lat", "long"} & set(row)
    assert len(row["card_id"]) == 64
    assert GOOD["cc_num"] not in [str(v) for v in row.values()]
    assert row["card_last4"] == "1111"
    assert row["birth_year"] == 1990


def test_same_card_always_gets_the_same_id(spark, silver):
    def card_id(**changes):
        return silver["clean_and_mask"](silver["add_checks"](make(spark, **changes))).first()["card_id"]
    assert card_id() == card_id(trans_num="t2", amt="9.99")
    assert card_id() != card_id(cc_num="4111111111111112")


def test_merchant_prefix_and_distance(spark, silver):
    row = silver["clean_and_mask"](silver["add_checks"](make(spark))).first()
    assert row["merchant"] == "Smith, Jones and Co"
    assert row["distance_km"] == pytest.approx(111.19, abs=0.1)  # one degree of latitude


def test_new_column_is_optional(spark, silver):
    old = silver["clean_and_mask"](silver["add_checks"](make(spark))).first()
    new = silver["clean_and_mask"](silver["add_checks"](make(spark, channel="online"))).first()
    assert old["channel"] is None
    assert new["channel"] == "online"


@pytest.mark.parametrize("changes, conflicts", [
    ({}, 0),                      # exact copy: nothing to review
    ({"amt": "35.50"}, 1),        # same ID, different amount
    ({"trans_num": "t2"}, 0),     # different transaction
])
def test_changed_copies_are_found(spark, silver, changes, conflicts):
    stored = silver["clean_and_mask"](silver["add_checks"](make(spark)))
    new = silver["add_checks"](make(spark, **changes))
    assert silver["find_conflicts"](new, stored).count() == conflicts
