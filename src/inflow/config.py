"""Shared constants for the Inflow project.

Everything that both the data generator and the pipeline need to agree on
(fund codes, channel names, landing sources, table names) lives here so there
is one source of truth.
"""
from __future__ import annotations

import os

# --------------------------------------------------------------------------
# Business reference data (fictional firm: Harbourlight Investments)
# --------------------------------------------------------------------------
FIRM_NAME = "Harbourlight Investments (fictional)"

FUNDS = {
    "HLUEI": "Harbourlight UK Equity Income",
    "HLGBD": "Harbourlight Global Bond",
    "HLSUS": "Harbourlight Sustainable Leaders",
    "HLMAB": "Harbourlight Multi-Asset Balanced",
}
FUND_CODES = list(FUNDS)

# Paid media channels (these carry spend and go into the marketing mix model)
PAID_CHANNELS = ["linkedin", "google_search", "display", "trade_press", "webinars"]

# Every channel a web session can be attributed to after standardisation
WEB_CHANNELS = PAID_CHANNELS + ["email", "organic_search", "direct", "referral"]

ADVISER_SEGMENTS = ["IFA", "Wealth Manager", "DFM", "Paraplanner"]

CONVERSION_TYPES = ["factsheet_download", "kid_download", "contact_form", "webinar_registration"]

# Landing-zone sources (one folder per source under the landing root)
SOURCES = {
    "ads_daily": "csv",
    "email_campaigns": "csv",
    "email_events": "json",
    "web_sessions": "json",
    "web_conversions": "json",
    "transactions": "csv",
    "contacts_cdc": "csv",
    "market_index": "csv",
}

# --------------------------------------------------------------------------
# Lakehouse naming (Unity Catalog: catalog.schema.table)
# --------------------------------------------------------------------------
BRONZE = "bronze"
SILVER = "silver"
GOLD = "gold"
OPS = "ops"


def catalog() -> str:
    return os.environ.get("INFLOW_CATALOG", "inflow")


def table(schema: str, name: str) -> str:
    return f"{catalog()}.{schema}.{name}"


def is_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ
