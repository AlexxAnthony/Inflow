"""Silver -> gold: business-ready tables for Power BI and modelling.

  channel_daily               spend, traffic and conversions per channel per day
  email_campaign_performance  deliverability, engagement and influenced inflows per send
  fund_flows_daily            gross / net flows per fund per day
  mmm_weekly                  one row per week, wide spend columns + outcome + controls
                              (the input table for the Adstock marketing mix model)
  funnel_monthly              adviser engagement funnel by segment
  attribution                 first-touch, last-touch and linear attribution of subscriptions
  contact_engagement          one row per adviser with an engagement tier for targeting
"""
from __future__ import annotations

from itertools import chain

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from inflow.config import FUNDS, PAID_CHANNELS

LOOKBACK_DAYS = 30


def _fund_name(code: Column) -> Column:
    m = F.create_map(*[F.lit(x) for x in chain.from_iterable(FUNDS.items())])
    return m[code]


def is_isa_season(d: Column) -> Column:
    m, day = F.month(d), F.dayofmonth(d)
    return ((m == 1) & (day >= 15)) | m.isin(2, 3) | ((m == 4) & (day <= 5))


def is_christmas(d: Column) -> Column:
    m, day = F.month(d), F.dayofmonth(d)
    return ((m == 12) & (day >= 20)) | ((m == 1) & (day <= 3))


def identified_sessions(sessions: DataFrame, identity: DataFrame) -> DataFrame:
    return sessions.join(identity.select("cookie_id", "contact_id"), "cookie_id", "inner")


# --------------------------------------------------------------------------
def channel_daily(ads: DataFrame, sessions: DataFrame, conversions: DataFrame) -> DataFrame:
    a = ads.groupBy("date", "channel").agg(
        F.sum("spend_gbp").alias("spend_gbp"), F.sum("impressions").alias("impressions"),
        F.sum("clicks").alias("clicks"))
    s = sessions.groupBy(F.col("session_date").alias("date"), "channel").agg(
        F.count(F.lit(1)).alias("sessions"),
        F.sum(F.when(F.col("pageviews") >= 2, 1).otherwise(0)).alias("engaged_sessions"))
    c = (conversions.join(sessions.select("session_id", "channel"), "session_id")
         .groupBy(F.to_date("converted_at").alias("date"), "channel")
         .agg(F.count(F.lit(1)).alias("conversions"),
              F.sum(F.when(F.col("conversion_type") == "contact_form", 1).otherwise(0)).alias("contact_forms")))
    out = (a.join(s, ["date", "channel"], "full").join(c, ["date", "channel"], "full")
           .fillna(0, subset=["spend_gbp", "impressions", "clicks", "sessions", "engaged_sessions",
                              "conversions", "contact_forms"]))
    return (out.withColumn("is_paid", F.col("channel").isin(*PAID_CHANNELS))
               .withColumn("cost_per_session", F.when(F.col("sessions") > 0, F.col("spend_gbp") / F.col("sessions")))
               .withColumn("cost_per_conversion",
                           F.when(F.col("conversions") > 0, F.col("spend_gbp") / F.col("conversions")))
               .orderBy("date", "channel"))


# --------------------------------------------------------------------------
def email_campaign_performance(campaigns: DataFrame, events: DataFrame, tx: DataFrame) -> DataFrame:
    def uniq(event_type):
        return F.countDistinct(F.when(F.col("event_type") == event_type, F.col("contact_id")))

    agg = events.groupBy("campaign_id").agg(
        uniq("sent").alias("sent"), uniq("bounce").alias("bounces"),
        uniq("open").alias("unique_opens"), uniq("click").alias("unique_clicks"),
        uniq("unsubscribe").alias("unsubscribes"))

    clicks = (events.filter("event_type = 'click'")
              .groupBy("campaign_id", "contact_id").agg(F.min("event_ts").alias("click_ts")))
    subs = tx.filter("tx_type = 'SUB'").select("contact_id", "tx_id", "trade_date", "amount_gbp")
    influenced = (clicks.join(subs, "contact_id")
                  .filter((F.col("trade_date") >= F.to_date("click_ts")) &
                          (F.col("trade_date") <= F.date_add(F.to_date("click_ts"), LOOKBACK_DAYS)))
                  .groupBy("campaign_id").agg(
                      F.countDistinct("tx_id").alias("influenced_subscriptions"),
                      F.sum("amount_gbp").alias("influenced_subscriptions_gbp")))

    out = (campaigns.select("campaign_id", "campaign_type", "subject", "fund_focus", "send_ts")
           .join(agg, "campaign_id", "left").join(influenced, "campaign_id", "left")
           .fillna(0, subset=["influenced_subscriptions", "influenced_subscriptions_gbp"]))
    delivered = F.col("sent") - F.col("bounces")
    return (out.withColumn("send_date", F.to_date("send_ts"))
               .withColumn("delivered", delivered)
               .withColumn("open_rate", F.col("unique_opens") / delivered)
               .withColumn("click_rate", F.col("unique_clicks") / delivered)
               .withColumn("click_to_open_rate", F.col("unique_clicks") / F.col("unique_opens"))
               .withColumn("unsubscribe_rate", F.col("unsubscribes") / delivered)
               .orderBy("send_ts"))


# --------------------------------------------------------------------------
def fund_flows_daily(tx: DataFrame) -> DataFrame:
    sub = F.when(F.col("tx_type") == "SUB", F.col("amount_gbp")).otherwise(0)
    red = F.when(F.col("tx_type") == "RED", F.col("amount_gbp")).otherwise(0)
    return (tx.groupBy(F.col("trade_date").alias("date"), "fund_code").agg(
                F.sum(sub).alias("gross_subscriptions_gbp"),
                F.sum(red).alias("gross_redemptions_gbp"),
                F.sum("signed_amount_gbp").alias("net_flows_gbp"),
                F.sum(F.when(F.col("tx_type") == "SUB", 1).otherwise(0)).alias("n_subscriptions"),
                F.sum(F.when(F.col("tx_type") == "RED", 1).otherwise(0)).alias("n_redemptions"))
            .withColumn("fund_name", _fund_name(F.col("fund_code")))
            .orderBy("date", "fund_code"))


# --------------------------------------------------------------------------
def mmm_weekly(ads: DataFrame, tx: DataFrame, events: DataFrame, market: DataFrame,
               sessions: DataFrame) -> DataFrame:
    """Weekly modelling table: one row per Monday-starting week."""
    wk = lambda c: F.to_date(F.date_trunc("week", c))  # noqa: E731
    bounds = tx.agg(F.min(wk(F.col("trade_date"))).alias("lo"), F.max(wk(F.col("trade_date"))).alias("hi"))
    spine = bounds.select(F.explode(F.sequence("lo", "hi", F.expr("INTERVAL 7 DAYS"))).alias("week_start"))

    spend = (ads.withColumn("week_start", wk(F.col("date")))
             .groupBy("week_start").pivot("channel", PAID_CHANNELS).agg(F.sum("spend_gbp")))
    spend = spend.select("week_start", *[F.col(c).alias(f"spend_{c}") for c in PAID_CHANNELS])

    flows = (tx.withColumn("week_start", wk(F.col("trade_date"))).groupBy("week_start").agg(
        F.sum(F.when(F.col("tx_type") == "SUB", F.col("amount_gbp")).otherwise(0)).alias("gross_subscriptions_gbp"),
        F.sum(F.when(F.col("tx_type") == "RED", F.col("amount_gbp")).otherwise(0)).alias("gross_redemptions_gbp"),
        F.sum("signed_amount_gbp").alias("net_flows_gbp"),
        F.sum(F.when(F.col("tx_type") == "SUB", 1).otherwise(0)).alias("n_subscriptions")))

    email = (events.filter("event_type IN ('sent', 'click')")
             .withColumn("week_start", wk(F.col("event_ts"))).groupBy("week_start").agg(
                 F.sum(F.when(F.col("event_type") == "sent", 1).otherwise(0)).alias("email_sends"),
                 F.sum(F.when(F.col("event_type") == "click", 1).otherwise(0)).alias("email_clicks")))

    organic = (sessions.filter("channel IN ('organic_search', 'direct')")
               .withColumn("week_start", wk(F.col("session_date")))
               .groupBy("week_start").agg(F.count(F.lit(1)).alias("organic_direct_sessions")))

    w_close = Window.partitionBy("week_start").orderBy(F.col("date").desc())
    closes = (market.withColumn("week_start", wk(F.col("date")))
              .withColumn("__rn", F.row_number().over(w_close)).filter("__rn = 1")
              .select("week_start", F.col("index_level").alias("index_close")))
    closes = closes.withColumn(
        "market_return_week",
        F.col("index_close") / F.lag("index_close").over(Window.orderBy("week_start")) - 1)

    out = (spine.join(spend, "week_start", "left").join(flows, "week_start", "left")
           .join(email, "week_start", "left").join(organic, "week_start", "left")
           .join(closes, "week_start", "left"))
    fill_cols = [f"spend_{c}" for c in PAID_CHANNELS] + [
        "gross_subscriptions_gbp", "gross_redemptions_gbp", "net_flows_gbp", "n_subscriptions",
        "email_sends", "email_clicks", "organic_direct_sessions"]
    end = F.date_add("week_start", 6)
    money_cols = [f"spend_{c}" for c in PAID_CHANNELS] + [
        "gross_subscriptions_gbp", "gross_redemptions_gbp", "net_flows_gbp"]
    # The newest week is usually still in progress; flag it so models can drop it.
    last_day = tx.agg(F.max("trade_date").alias("__last_day"))
    out = (out.crossJoin(last_day)
              .withColumn("days_in_week",
                          F.least(F.lit(7), F.datediff("__last_day", "week_start") + 1).cast("int"))
              .withColumn("is_complete_week", (F.col("days_in_week") == 7).cast("int"))
              .drop("__last_day"))
    out = out.fillna(0, subset=fill_cols)
    out = out.select(*[F.round(c, 2).alias(c) if c in money_cols else F.col(c) for c in out.columns])
    return (out
               .withColumn("total_paid_spend_gbp",
                           F.round(sum(F.col(f"spend_{c}") for c in PAID_CHANNELS), 2))
               .withColumn("isa_season", (is_isa_season(F.col("week_start")) | is_isa_season(end)).cast("int"))
               .withColumn("isa_deadline_weeks", (((F.month(end) == 3) & (F.dayofmonth(end) >= 10)) |
                                                  ((F.month("week_start") == 4) & (F.dayofmonth("week_start") <= 5))
                                                  ).cast("int"))
               .withColumn("christmas", (is_christmas(F.col("week_start")) | is_christmas(end)).cast("int"))
               .withColumn("august", (F.month("week_start") == 8).cast("int"))
               .orderBy("week_start"))


# --------------------------------------------------------------------------
def funnel_monthly(dim_contact: DataFrame, events: DataFrame, ident_sessions: DataFrame,
                   conversions: DataFrame, tx: DataFrame) -> DataFrame:
    month = lambda c: F.trunc(c, "month")  # noqa: E731
    stages = [
        events.filter("event_type = 'sent'").select(month(F.to_date("event_ts")).alias("month"), "contact_id",
                                                    F.lit("1_emailed").alias("stage")),
        events.filter("event_type = 'click'").select(month(F.to_date("event_ts")).alias("month"), "contact_id",
                                                     F.lit("2_clicked").alias("stage")),
        ident_sessions.select(month(F.col("session_date")).alias("month"), "contact_id",
                              F.lit("3_visited_site").alias("stage")),
        conversions.join(ident_sessions.select("session_id", "contact_id"), "session_id")
                   .select(month(F.to_date("converted_at")).alias("month"), "contact_id",
                           F.lit("4_converted").alias("stage")),
        tx.filter("tx_type = 'SUB'").select(month(F.col("trade_date")).alias("month"), "contact_id",
                                            F.lit("5_invested").alias("stage")),
    ]
    long = stages[0]
    for s in stages[1:]:
        long = long.unionByName(s)
    seg = dim_contact.filter("is_current").select("contact_id", "segment")
    return (long.distinct().join(seg, "contact_id", "left").fillna("Unknown", subset=["segment"])
                .groupBy("month", "segment").pivot("stage").agg(F.countDistinct("contact_id"))
                .fillna(0).orderBy("month", "segment"))


# --------------------------------------------------------------------------
def attribution(tx: DataFrame, ident_sessions: DataFrame) -> DataFrame:
    """Rules-based attribution of subscriptions to identified web touchpoints.

    Only advisers we can identify (via email-click cookies) can be attributed,
    which biases these models towards email. That bias is the point of comparing
    them with the marketing mix model in the README.
    """
    subs = tx.filter("tx_type = 'SUB'").select("tx_id", "contact_id", "trade_date", "amount_gbp")
    touches = ident_sessions.select("contact_id", F.col("started_at").alias("touch_ts"), "channel")
    j = (subs.join(touches, "contact_id", "left")
         .where(F.col("touch_ts").isNull() |
                ((F.to_date("touch_ts") <= F.col("trade_date")) &
                 (F.to_date("touch_ts") >= F.date_sub("trade_date", LOOKBACK_DAYS)))))
    # transactions whose only matches fell outside the window need to come back as unattributed
    matched = j.filter(F.col("touch_ts").isNotNull())
    unmatched = subs.join(matched.select("tx_id").distinct(), "tx_id", "left_anti")

    w = Window.partitionBy("tx_id")
    m = (matched.withColumn("n", F.count(F.lit(1)).over(w))
                .withColumn("first_rank", F.row_number().over(w.orderBy("touch_ts")))
                .withColumn("last_rank", F.row_number().over(w.orderBy(F.col("touch_ts").desc()))))

    def model(name, df, weight):
        return df.groupBy("channel").agg(
            F.sum(weight).alias("attributed_subscriptions"),
            F.sum(weight * F.col("amount_gbp")).alias("attributed_gbp")).withColumn("model", F.lit(name))

    un = unmatched.agg(F.count(F.lit(1)).cast("double").alias("attributed_subscriptions"),
                       F.sum("amount_gbp").alias("attributed_gbp")).withColumn("channel", F.lit("unattributed"))
    parts = []
    for name, df, weight in (("first_touch", m.filter("first_rank = 1"), F.lit(1.0)),
                             ("last_touch", m.filter("last_rank = 1"), F.lit(1.0)),
                             ("linear", m, 1.0 / F.col("n"))):
        parts.append(model(name, df, weight))
        parts.append(un.withColumn("model", F.lit(name)))
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    total = Window.partitionBy("model")
    return (out.withColumn("share_of_gbp", F.col("attributed_gbp") / F.sum("attributed_gbp").over(total))
               .select("model", "channel", "attributed_subscriptions", "attributed_gbp", "share_of_gbp")
               .orderBy("model", F.col("attributed_gbp").desc()))


# --------------------------------------------------------------------------
def contact_engagement(dim_contact: DataFrame, events: DataFrame, ident_sessions: DataFrame,
                       conversions: DataFrame, tx: DataFrame) -> DataFrame:
    as_of = tx.agg(F.max("trade_date")).collect()[0][0]
    d90 = F.date_sub(F.lit(as_of), 90)
    d365 = F.date_sub(F.lit(as_of), 365)

    clicks = (events.filter("event_type = 'click'")
              .groupBy("contact_id").agg(
                  F.sum(F.when(F.to_date("event_ts") >= d90, 1).otherwise(0)).alias("email_clicks_90d"),
                  F.max(F.to_date("event_ts")).alias("last_click")))
    sess = ident_sessions.groupBy("contact_id").agg(
        F.sum(F.when(F.col("session_date") >= d90, 1).otherwise(0)).alias("sessions_90d"),
        F.max("session_date").alias("last_visit"))
    conv = (conversions.join(ident_sessions.select("session_id", "contact_id"), "session_id")
            .groupBy("contact_id").agg(
                F.sum(F.when(F.to_date("converted_at") >= d90, 1).otherwise(0)).alias("conversions_90d")))
    inv = (tx.filter("tx_type = 'SUB'").groupBy("contact_id").agg(
        F.sum(F.when(F.col("trade_date") >= d365, F.col("amount_gbp")).otherwise(0)).alias("subscriptions_12m_gbp"),
        F.max("trade_date").alias("last_subscription")))

    base = dim_contact.filter("is_current").select("contact_id", "firm_id", "firm_name", "segment",
                                                   "region", "consent_email", "created_at")
    out = (base.join(clicks, "contact_id", "left").join(sess, "contact_id", "left")
           .join(conv, "contact_id", "left").join(inv, "contact_id", "left")
           .fillna(0, subset=["email_clicks_90d", "sessions_90d", "conversions_90d", "subscriptions_12m_gbp"]))
    last = F.greatest("last_click", "last_visit", "last_subscription")
    days = F.datediff(F.lit(as_of), last)
    tier = (F.when(last.isNull(), "Dormant")
            .when((days <= 14) & ((F.col("conversions_90d") > 0) | (F.col("email_clicks_90d") >= 3)), "Hot")
            .when(days <= 60, "Warm").when(days <= 180, "Cold").otherwise("Dormant"))
    return (out.withColumn("last_activity_date", last).withColumn("days_since_activity", days)
               .withColumn("engagement_tier", tier).withColumn("as_of_date", F.lit(as_of)))
