import pytest
from conftest import load_functions


@pytest.fixture(scope="module")
def pick_issues(spark, tmp_path_factory):
    clean = tmp_path_factory.mktemp("clean")
    for month in ["2019_01", "2019_06", "2020_07"]:
        (spark.range(20000).selectExpr("concat('t', id) AS trans_num", "'misc_net' AS category")
         .write.option("header", True).csv(str(clean / f"batch_month={month}")))
    return load_functions("03_bad_data_generator.py", ["pick_issues"], spark=spark, clean=str(clean),
                          LATE_MONTHS=["2019_06"], NEW_COLUMN_FROM="2020_07")["pick_issues"]


def shares(df):
    n = df.count()
    return {r["issue"]: r["count"] / n for r in df.groupBy("issue").count().collect()}


def test_rerun_picks_the_same_rows(pick_issues):
    first, second = pick_issues("2019_01"), pick_issues("2019_01")
    assert first.exceptAll(second).count() == 0


def test_shares_are_close_to_the_plan(pick_issues):
    s = shares(pick_issues("2019_01"))
    assert s["missing_card"] == pytest.approx(0.003, abs=0.0015)
    assert s["missing_amount"] == pytest.approx(0.003, abs=0.0015)
    assert s["negative_amount"] == pytest.approx(0.004, abs=0.0015)
    assert s["duplicate"] == pytest.approx(0.01, abs=0.003)
    assert "late" not in s


def test_only_late_months_have_late_rows(pick_issues):
    assert shares(pick_issues("2019_06"))["late"] == pytest.approx(0.05, abs=0.006)


def test_new_column_starts_in_the_right_month(pick_issues):
    assert "channel" not in pick_issues("2019_01").columns
    assert "channel" in pick_issues("2020_07").columns
