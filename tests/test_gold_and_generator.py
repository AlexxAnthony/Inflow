from datetime import date, datetime

import pytest

from inflow.generator.simulate import Simulator
from inflow.transforms import gold as G


def test_attribution_respects_lookback_and_models(spark):
    tx = spark.createDataFrame([
        ("T1", "C1", date(2025, 3, 20), "SUB", 100.0),   # touches 10 and 2 days before
        ("T2", "C2", date(2025, 3, 20), "SUB", 50.0),    # only touch is 40 days before -> unattributed
        ("T3", "C1", date(2025, 3, 20), "RED", 999.0),   # redemptions are ignored
    ], "tx_id string, contact_id string, trade_date date, tx_type string, amount_gbp double")
    touches = spark.createDataFrame([
        ("C1", datetime(2025, 3, 10, 9), "linkedin"),
        ("C1", datetime(2025, 3, 18, 9), "email"),
        ("C2", datetime(2025, 2, 8, 9), "display"),
    ], "contact_id string, started_at timestamp, channel string")
    out = {(r.model, r.channel): r.attributed_gbp for r in G.attribution(tx, touches).collect()}
    assert out[("first_touch", "linkedin")] == 100.0
    assert out[("last_touch", "email")] == 100.0
    assert out[("linear", "linkedin")] == pytest.approx(50.0)
    assert out[("linear", "unattributed")] == 50.0
    assert ("last_touch", "display") not in out


def test_mmm_weekly_spend_reconciles_to_ads(spark):
    ads = spark.createDataFrame([
        (date(2025, 1, 6), "linkedin", 100.0), (date(2025, 1, 12), "linkedin", 50.0),   # Mon + Sun same week
        (date(2025, 1, 13), "display", 70.0)],
        "date date, channel string, spend_gbp double")
    tx = spark.createDataFrame([
        (date(2025, 1, 7), "SUB", 1000.0, 1000.0), (date(2025, 1, 14), "RED", 400.0, -400.0)],
        "trade_date date, tx_type string, amount_gbp double, signed_amount_gbp double")
    events = spark.createDataFrame([("click", datetime(2025, 1, 7, 9))], "event_type string, event_ts timestamp")
    market = spark.createDataFrame([(date(2025, 1, 10), 100.0), (date(2025, 1, 17), 102.0)],
                                   "date date, index_level double")
    sessions = spark.createDataFrame([("direct", date(2025, 1, 7))], "channel string, session_date date")
    rows = G.mmm_weekly(ads, tx, events, market, sessions).collect()
    assert [r.week_start for r in rows] == [date(2025, 1, 6), date(2025, 1, 13)]
    assert rows[0].spend_linkedin == 150.0 and rows[1].spend_display == 70.0
    assert rows[1].net_flows_gbp == -400.0
    assert rows[1].market_return_week == pytest.approx(0.02)
    assert rows[0].isa_season == 0 and rows[1].isa_season == 1
    # last trade is Tue 14 Jan, so the second week holds only 2 days so far
    assert [r.days_in_week for r in rows] == [7, 2]
    assert [r.is_complete_week for r in rows] == [1, 0]


def test_generator_is_deterministic_per_day():
    """Day N must be identical however far ahead you simulate - required for next_day mode."""
    a, b = Simulator(date(2025, 1, 6), n_initial_contacts=200), Simulator(date(2025, 1, 6), n_initial_contacts=200)
    for i in range(10):
        da, db = a.step(i), b.step(i)
    for src in da:
        assert da[src].equals(db[src]), src
