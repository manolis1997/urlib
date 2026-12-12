import datetime as dt

import pytest

TARGET = "customers_scd"
OPEN_END_DATE = dt.date(9999, 12, 31)


@pytest.fixture
def load(local_session):
    """Return a function that merges one batch of (id, name, city) rows into an empty target."""
    from urlib.silver_scd import ScdTypeTwo

    local_session.sql(f"DROP TABLE IF EXISTS {TARGET}")
    local_session.sql(
        f"""CREATE TABLE {TARGET} (
            id INT, name STRING, city STRING,
            key STRING, hash STRING, start_date TIMESTAMP, end_date DATE, is_active STRING
        ) USING DELTA"""
    )

    def run(rows):
        source = local_session.createDataFrame(rows, "id INT, name STRING, city STRING")
        ScdTypeTwo(source, ["id"], ["name", "city"], TARGET).merge_source_to_target

    yield run
    local_session.sql(f"DROP TABLE IF EXISTS {TARGET}")


def history(spark):
    rows = spark.table(TARGET).collect()
    return sorted((r.id, r.name, r.city, r.is_active) for r in rows)


def test_new_keys_are_inserted_as_active(local_session, load):
    load([(1, "Ann", "Athens"), (2, "Bob", "Patras")])
    assert history(local_session) == [(1, "Ann", "Athens", "Y"), (2, "Bob", "Patras", "Y")]
    assert {r.end_date for r in local_session.table(TARGET).collect()} == {OPEN_END_DATE}


def test_change_closes_old_version_and_inserts_new_one(local_session, load):
    load([(1, "Ann", "Athens")])
    load([(1, "Ann", "Volos")])
    assert history(local_session) == [(1, "Ann", "Athens", "N"), (1, "Ann", "Volos", "Y")]
    end_dates = {r.is_active: r.end_date for r in local_session.table(TARGET).collect()}
    assert end_dates["Y"] == OPEN_END_DATE
    assert end_dates["N"] < OPEN_END_DATE


def test_rerunning_the_same_batch_changes_nothing(local_session, load):
    load([(1, "Ann", "Athens")])
    load([(1, "Ann", "Volos"), (2, "Bob", "Patras")])
    before = local_session.table(TARGET).collect()
    load([(1, "Ann", "Volos"), (2, "Bob", "Patras")])
    assert sorted(local_session.table(TARGET).collect()) == sorted(before)


def test_value_returning_to_an_old_one_creates_a_third_version(local_session, load):
    load([(1, "Ann", "Athens")])
    load([(1, "Ann", "Volos")])
    load([(1, "Ann", "Athens")])
    assert history(local_session) == [
        (1, "Ann", "Athens", "N"),
        (1, "Ann", "Athens", "Y"),
        (1, "Ann", "Volos", "N"),
    ]


def test_key_missing_from_the_batch_stays_active(local_session, load):
    load([(1, "Ann", "Athens"), (2, "Bob", "Patras")])
    load([(2, "Bob", "Volos")])
    assert (1, "Ann", "Athens", "Y") in history(local_session)


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="known bug: concat_ws skips NULLs, so ('a', NULL) and (NULL, 'a') get the same hash",
)
def test_value_moving_between_nullable_columns_is_a_change(local_session, load):
    load([(1, "a", None)])
    load([(1, None, "a")])
    assert local_session.table(TARGET).count() == 2
