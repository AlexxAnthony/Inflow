"""Bronze -> silver transformations.

Each source has a SilverSpec: how to clean/type it, its business key (for
de-duplication and MERGE), and its data-quality rules. run_silver applies them
in a fixed order: clean -> de-duplicate -> enrich with reference data -> rules.

These functions only take and return DataFrames, so they are unit-tested
locally and reused unchanged by the Databricks jobs.
"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from inflow.config import CONVERSION_TYPES, FUND_CODES
from inflow.transforms.quality import QualityResult, Rule, apply_rules
from inflow.utils import safe_cache

META = ["_source_file", "_ingested_at"]


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def latest_per_key(df: DataFrame, keys: list[str], order_cols=("_ingested_at", "_source_file")) -> DataFrame:
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_cols])
    return df.withColumn("__rn", F.row_number().over(w)).filter("__rn = 1").drop("__rn")


def channel_from_utm(source: Column, medium: Column) -> Column:
    """Map messy UTM source/medium pairs onto one clean channel name."""
    s, m = F.lower(F.trim(source)), F.lower(F.trim(medium))
    return (F.when(m == "email", "email")
            .when((m == "cpc") & s.isin("google", "bing"), "google_search")
            .when(m == "organic", "organic_search")
            .when((m == "paid_social") & s.isin("linkedin", "li", "linkedin.com"), "linkedin")
            .when(m == "display", "display")
            .when(s.isin("adviser_weekly", "fund_review"), "trade_press")
            .when((m == "event") | (s == "webinar"), "webinars")
            .when(s == "(direct)", "direct")
            .when(m == "referral", "referral")
            .otherwise("other"))


def _col_or_null(df: DataFrame, name: str, dtype: str = "string") -> Column:
    return F.col(name).cast(dtype) if name in df.columns else F.lit(None).cast(dtype)


def _ts(c: Column) -> Column:
    return F.to_timestamp(c)


def _with_meta(df: DataFrame) -> list[Column]:
    return [_col_or_null(df, "_source_file").alias("_source_file"),
            _col_or_null(df, "_ingested_at", "timestamp").alias("_ingested_at")]


# --------------------------------------------------------------------------
# Per-source cleaning
# --------------------------------------------------------------------------
def clean_ads(df: DataFrame) -> DataFrame:
    currency = _col_or_null(df, "currency")
    if "_rescued_data" in df.columns:  # Auto Loader rescue mode puts new columns here
        currency = F.coalesce(currency, F.get_json_object("_rescued_data", "$.currency"))
    return df.select(
        F.to_date("date").alias("date"),
        F.lower(F.trim("channel")).alias("channel"),
        F.trim("campaign_id").alias("campaign_id"),
        F.col("campaign_name"), F.col("fund_focus"),
        F.col("spend").cast("double").alias("spend_gbp"),
        F.col("impressions").cast("long").alias("impressions"),
        F.col("clicks").cast("long").alias("clicks"),
        F.coalesce(F.upper(F.trim(currency)), F.lit("GBP")).alias("currency"),
        *_with_meta(df),
    )


def clean_email_campaigns(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("campaign_id"), F.col("campaign_type"), F.col("subject"),
        F.nullif(F.trim("fund_focus"), F.lit("")).alias("fund_focus"),
        _ts(F.col("send_ts")).alias("send_ts"),
        F.col("audience_size").cast("int").alias("audience_size"),
        *_with_meta(df),
    )


def clean_email_events(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("eventId").alias("event_id"), F.col("campaignId").alias("campaign_id"),
        F.col("contactId").alias("contact_id"), F.lower(F.col("eventType")).alias("event_type"),
        _ts(F.col("eventTimestamp")).alias("event_ts"),
        F.col("cookieId").alias("cookie_id"), F.col("linkUrl").alias("link_url"),
        *_with_meta(df),
    )


def clean_web_sessions(df: DataFrame) -> DataFrame:
    return (df.select(
        F.col("sessionId").alias("session_id"), F.col("cookieId").alias("cookie_id"),
        _ts(F.col("startedAt")).alias("started_at"),
        F.lower(F.trim("trafficSource.source")).alias("utm_source"),
        F.lower(F.trim("trafficSource.medium")).alias("utm_medium"),
        F.col("trafficSource.campaign").alias("utm_campaign"),
        F.col("device.category").alias("device_category"),
        F.col("device.userAgent").alias("user_agent"),
        F.col("landingPage").alias("landing_page"),
        F.col("pageviews").cast("int").alias("pageviews"),
        F.col("durationSeconds").cast("int").alias("duration_s"),
        *_with_meta(df),
    ).withColumn("session_date", F.to_date("started_at"))
     .withColumn("channel", channel_from_utm(F.col("utm_source"), F.col("utm_medium"))))


def clean_web_conversions(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("conversionId").alias("conversion_id"), F.col("sessionId").alias("session_id"),
        _ts(F.col("convertedAt")).alias("converted_at"),
        F.col("conversionType").alias("conversion_type"), F.col("fundCode").alias("fund_code"),
        *_with_meta(df),
    )


def clean_transactions(df: DataFrame) -> DataFrame:
    amount = F.col("amount_gbp").cast("double")
    tx_type = F.upper(F.trim("tx_type"))
    return df.select(
        F.col("tx_id"), F.to_date("trade_date").alias("trade_date"),
        F.col("contact_id"), F.col("firm_id"), F.upper(F.trim("fund_code")).alias("fund_code"),
        tx_type.alias("tx_type"), amount.alias("amount_gbp"),
        F.when(tx_type == "RED", -amount).otherwise(amount).alias("signed_amount_gbp"),
        F.col("platform"), *_with_meta(df),
    )


def clean_market_index(df: DataFrame) -> DataFrame:
    return df.select(F.to_date("date").alias("date"),
                     F.col("index_level").cast("double").alias("index_level"), *_with_meta(df))


# --------------------------------------------------------------------------
# Reference-data enrichment (used by rules that need another table)
# --------------------------------------------------------------------------
def enrich_email_events(df: DataFrame, ctx: dict[str, DataFrame]) -> DataFrame:
    known = ctx["email_campaigns"].select("campaign_id").distinct().withColumn("_ref_campaign_known", F.lit(True))
    return df.join(F.broadcast(known), "campaign_id", "left")


# --------------------------------------------------------------------------
# Specs
# --------------------------------------------------------------------------
@dataclass
class SilverSpec:
    source: str
    clean: Callable[[DataFrame], DataFrame]
    keys: list[str]
    rules: list[Rule]
    enrich: Callable[[DataFrame, dict], DataFrame] | None = None
    needs: list[str] = field(default_factory=list)


_funds = ", ".join(f"'{f}'" for f in FUND_CODES)
_convs = ", ".join(f"'{c}'" for c in CONVERSION_TYPES)

SPECS: dict[str, SilverSpec] = {
    "ads_daily": SilverSpec("ads_daily", clean_ads, ["date", "campaign_id"], [
        Rule("date_present", "date IS NOT NULL", description="Row has a valid date"),
        Rule("non_negative_spend", "spend_gbp >= 0", description="Spend cannot be negative"),
        Rule("clicks_le_impressions", "impressions = 0 OR clicks <= impressions",
             description="Clicks cannot exceed impressions"),
        Rule("gbp_only", "currency = 'GBP'", description="Non-GBP spend held back until FX is handled"),
    ]),
    "email_campaigns": SilverSpec("email_campaigns", clean_email_campaigns, ["campaign_id"], [
        Rule("send_ts_present", "send_ts IS NOT NULL"),
    ]),
    "email_events": SilverSpec("email_events", clean_email_events, ["event_id"], [
        Rule("contact_id_present", "contact_id IS NOT NULL", description="Event must belong to a contact"),
        Rule("known_event_type", "event_type IN ('sent','open','click','bounce','unsubscribe')"),
        Rule("known_campaign", "_ref_campaign_known", description="Event must reference a sent campaign"),
    ], enrich=enrich_email_events, needs=["email_campaigns"]),
    "web_sessions": SilverSpec("web_sessions", clean_web_sessions, ["session_id"], [
        Rule("not_bot", "NOT (lower(user_agent) RLIKE 'bot|crawler|spider' OR (duration_s = 0 AND pageviews > 20))",
             description="Bot / crawler traffic"),
        Rule("mapped_channel", "channel <> 'other'", action="warn",
             description="UTM pair not recognised by the channel mapping"),
    ]),
    "web_conversions": SilverSpec("web_conversions", clean_web_conversions, ["conversion_id"], [
        Rule("session_id_present", "session_id IS NOT NULL"),
        Rule("known_conversion_type", f"conversion_type IN ({_convs})"),
    ]),
    "transactions": SilverSpec("transactions", clean_transactions, ["tx_id"], [
        Rule("known_fund", f"fund_code IN ({_funds})", description="Fund code must exist"),
        Rule("positive_amount", "amount_gbp > 0", description="Zero/negative deal amounts"),
        Rule("known_tx_type", "tx_type IN ('SUB','RED')"),
        Rule("contact_id_present", "contact_id IS NOT NULL"),
    ]),
    "market_index": SilverSpec("market_index", clean_market_index, ["date"], [
        Rule("positive_level", "index_level > 0"),
    ]),
}

# Order matters: sources listed in another source's `needs` must be built first
SILVER_ORDER = ["email_campaigns", "ads_daily", "email_events", "web_sessions",
                "web_conversions", "transactions", "market_index"]


def run_silver(bronze: DataFrame, spec: SilverSpec, ctx: dict[str, DataFrame] | None = None) -> QualityResult:
    ctx = ctx or {}
    cleaned = safe_cache(spec.clean(bronze))
    before = cleaned.count()
    deduped = latest_per_key(cleaned, spec.keys)
    if spec.enrich:
        deduped = spec.enrich(deduped, ctx)
    res = apply_rules(deduped, spec.rules, spec.source)
    helper = [c for c in deduped.columns if c.startswith("_ref_")]
    res.clean = res.clean.drop(*helper)
    res.quarantine = res.quarantine.drop(*helper)
    after = res.metrics[0]["total_rows"] if res.metrics else deduped.count()
    res.metrics.append({"table": spec.source, "rule": "duplicates_removed", "action": "dedupe",
                        "failed_rows": int(before - after), "total_rows": int(before),
                        "description": f"Duplicate rows on key {spec.keys}"})
    return res


# --------------------------------------------------------------------------
# Contacts: SCD Type 2 dimension and cookie -> contact identity map
# --------------------------------------------------------------------------
def build_dim_contact(cdc: DataFrame) -> DataFrame:
    """Full history of each adviser contact, one row per version (SCD Type 2).

    The CDC feed sends a full snapshot of the contact whenever something
    changes (firm move, consent withdrawn, role change).
    """
    attrs = ["firm_id", "firm_name", "segment", "region", "email_hash", "consent_email"]
    typed = cdc.select(
        "contact_id", "firm_id", "firm_name", "segment", "region", "email_hash",
        (F.lower(F.col("consent_email").cast("string")) == "true").alias("consent_email"),
        F.to_date("created_at").alias("created_at"),
        _ts(F.col("updated_at")).alias("updated_at"),
        *_with_meta(cdc),
    )
    typed = latest_per_key(typed, ["contact_id", "updated_at"])
    w = Window.partitionBy("contact_id").orderBy("updated_at")
    # drop versions where nothing we track changed
    changed = F.lit(False)
    for a in attrs:
        changed = changed | ~F.lag(a).over(w).eqNullSafe(F.col(a))
    versions = typed.withColumn("__changed", F.lag("contact_id").over(w).isNull() | changed) \
                    .filter("__changed").drop("__changed")
    return (versions
            .withColumn("valid_from", F.col("updated_at"))
            .withColumn("valid_to", F.lead("updated_at").over(w))
            .withColumn("is_current", F.col("valid_to").isNull())
            .withColumn("version", F.row_number().over(w))
            .select("contact_id", "version", *attrs, "created_at", "valid_from", "valid_to", "is_current"))


def build_identity_map(email_events: DataFrame) -> DataFrame:
    """Link website cookies to known contacts via tracked email clicks."""
    clicks = email_events.filter((F.col("event_type") == "click") & F.col("cookie_id").isNotNull())
    agg = clicks.groupBy("cookie_id", "contact_id").agg(
        F.count(F.lit(1)).alias("n_clicks"), F.min("event_ts").alias("first_seen"),
        F.max("event_ts").alias("last_seen"))
    w = Window.partitionBy("cookie_id").orderBy(F.col("n_clicks").desc(), F.col("last_seen").desc())
    return (agg.withColumn("__rn", F.row_number().over(w)).filter("__rn = 1").drop("__rn")
               .withColumn("match_method", F.lit("email_click")))
