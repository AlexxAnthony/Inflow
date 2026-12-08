from datetime import datetime

from pyspark.sql import functions as F

from inflow.transforms.quality import Rule, apply_rules
from inflow.transforms.silver import SPECS, build_dim_contact, build_identity_map, channel_from_utm, run_silver

TS = datetime(2025, 1, 6, 9, 0)


def test_channel_mapping_handles_messy_utms(spark):
    pairs = [("LinkedIn", "paid_social", "linkedin"), ("li", "Paid_Social", "linkedin"),
             ("Google", "CPC", "google_search"), ("google", "organic", "organic_search"),
             ("Act-On", "Email", "email"), ("Adviser_Weekly", "referral", "trade_press"),
             ("(direct)", "(none)", "direct"), ("trustnet_sim", "referral", "referral"),
             ("mystery", "unknown", "other")]
    df = spark.createDataFrame([(s, m) for s, m, _ in pairs], "s string, m string")
    got = [r.ch for r in df.select(channel_from_utm(F.col("s"), F.col("m")).alias("ch")).collect()]
    assert got == [e for *_, e in pairs]


def test_apply_rules_splits_rows_and_counts_failures(spark):
    df = spark.createDataFrame([(1, 10.0), (2, -5.0), (3, None)], "id int, x double")
    res = apply_rules(df, [Rule("non_negative", "x >= 0"), Rule("big", "x > 5", action="warn")], "t")
    assert sorted(r.id for r in res.clean.collect()) == [1]
    q = {r.id: r._dq_reasons for r in res.quarantine.collect()}
    assert q == {2: ["non_negative"], 3: ["non_negative"]}  # NULL fails the rule, never silently passes
    counts = {m["rule"]: m["failed_rows"] for m in res.metrics}
    assert counts == {"non_negative": 2, "big": 2}


def _ads(spark, rows, with_currency=False):
    cols = "date string, channel string, campaign_id string, campaign_name string, fund_focus string, " \
           "spend string, impressions string, clicks string, _source_file string, _ingested_at timestamp"
    if with_currency:
        cols += ", currency string"
    return spark.createDataFrame(rows, cols)


def test_ads_quality_rules_and_dedupe(spark):
    base = ("2025-01-06", "linkedin", "LI_1", "n", "HLUEI")
    rows = [
        (*base, "100.0", "1000", "10", "f1.csv", TS),
        (*base, "100.0", "1000", "10", "f1_resend.csv", TS),           # vendor re-sent the file
        ("2025-01-06", "display", "DI_1", "n", "HLUEI", "-50", "100", "1", "f1.csv", TS),   # negative
        ("2025-01-06", "google_search", "GO_1", "n", "HLUEI", "20", "10", "99", "f1.csv", TS),  # clicks > impr
    ]
    res = run_silver(_ads(spark, rows), SPECS["ads_daily"])
    assert res.clean.count() == 1
    reasons = sorted(r._dq_reasons[0] for r in res.quarantine.collect())
    assert reasons == ["clicks_le_impressions", "non_negative_spend"]
    dup = next(m for m in res.metrics if m["rule"] == "duplicates_removed")
    assert dup["failed_rows"] == 1


def test_ads_schema_drift_currency_is_picked_up(spark):
    rows = [("2026-03-02", "linkedin", "LI_1", "n", "HLUEI", "100", "1000", "10", "f.csv", TS, "EUR"),
            ("2026-03-02", "display", "DI_1", "n", "HLUEI", "100", "1000", "10", "f.csv", TS, None)]
    res = run_silver(_ads(spark, rows, with_currency=True), SPECS["ads_daily"])
    assert [r.channel for r in res.clean.collect()] == ["display"]  # missing currency defaults to GBP
    assert res.quarantine.collect()[0]._dq_reasons == ["gbp_only"]


def test_email_events_with_unknown_campaign_are_quarantined(spark):
    camps = spark.createDataFrame([("EM1",)], "campaign_id string")
    ev = spark.createDataFrame([
        ("e1", "EM1", "C1", "click", "2025-01-06T09:00:00Z", "k1", None, "f", TS),
        ("e2", "EM_UNKNOWN", "C1", "click", "2025-01-06T09:00:00Z", "k1", None, "f", TS),
        ("e3", "EM1", None, "open", "2025-01-06T09:00:00Z", None, None, "f", TS),
    ], "eventId string, campaignId string, contactId string, eventType string, eventTimestamp string, "
       "cookieId string, linkUrl string, _source_file string, _ingested_at timestamp")
    res = run_silver(ev, SPECS["email_events"], {"email_campaigns": camps})
    assert [r.event_id for r in res.clean.collect()] == ["e1"]
    q = {r.event_id: r._dq_reasons for r in res.quarantine.collect()}
    assert q == {"e2": ["known_campaign"], "e3": ["contact_id_present"]}
    assert "_ref_campaign_known" not in res.clean.columns


def test_bot_sessions_are_quarantined(spark):
    rows = [("s1", "k1", "2025-01-06T10:00:00Z", ("google", "organic", ""), ("desktop", "Mozilla/5.0"), "/", 3, 120),
            ("s2", "k2", "2025-01-06T10:00:00Z", ("google", "organic", ""), ("desktop", "SimBot/2.1"), "/", 2, 30),
            ("s3", "k3", "2025-01-06T10:00:00Z", ("google", "organic", ""), ("desktop", "Mozilla/5.0"), "/", 250, 0)]
    df = spark.createDataFrame(rows, "sessionId string, cookieId string, startedAt string, "
                                     "trafficSource struct<source:string,medium:string,campaign:string>, "
                                     "device struct<category:string,userAgent:string>, landingPage string, "
                                     "pageviews long, durationSeconds long")
    res = run_silver(df, SPECS["web_sessions"])
    assert [r.session_id for r in res.clean.collect()] == ["s1"]


def test_dim_contact_scd2(spark):
    cdc = spark.createDataFrame([
        ("I", "C1", "F1", "Firm One", "IFA", "London", "h", "True", "2024-01-01", "2025-01-01T06:00:00Z"),
        ("U", "C1", "F2", "Firm Two", "IFA", "London", "h", "True", "2024-01-01", "2025-03-01T06:00:00Z"),
        ("U", "C1", "F2", "Firm Two", "IFA", "London", "h", "True", "2024-01-01", "2025-04-01T06:00:00Z"),  # no change
        ("U", "C1", "F2", "Firm Two", "IFA", "London", "h", "False", "2024-01-01", "2025-05-01T06:00:00Z"),
    ], "op string, contact_id string, firm_id string, firm_name string, segment string, region string, "
       "email_hash string, consent_email string, created_at string, updated_at string")
    dim = build_dim_contact(cdc).orderBy("version").collect()
    assert [(r.version, r.firm_id, r.consent_email, r.is_current) for r in dim] == [
        (1, "F1", True, False), (2, "F2", True, False), (3, "F2", False, True)]
    assert dim[0].valid_to == dim[1].valid_from


def test_identity_map_picks_most_used_contact_per_cookie(spark):
    ev = spark.createDataFrame([
        ("C1", "click", "k1", TS), ("C1", "click", "k1", TS), ("C2", "click", "k1", TS),
        ("C3", "open", "k9", TS)], "contact_id string, event_type string, cookie_id string, event_ts timestamp")
    m = {r.cookie_id: r.contact_id for r in build_identity_map(ev).collect()}
    assert m == {"k1": "C1"}
