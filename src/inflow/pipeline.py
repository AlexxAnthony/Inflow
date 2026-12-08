"""Orchestration shared by the local runner and the Databricks jobs.

Storage is abstracted behind two tiny callables:
    read(layer, name)  -> DataFrame
    write(df, layer, name, mode)
so the same silver/gold logic runs against local Parquet or Unity Catalog Delta.
"""
from __future__ import annotations

import glob
import os
import uuid
from collections.abc import Callable
from datetime import datetime, timezone

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from inflow.config import BRONZE, GOLD, OPS, SILVER, SOURCES
from inflow.transforms import gold as G
from inflow.transforms.silver import SILVER_ORDER, SPECS, build_dim_contact, build_identity_map, run_silver
from inflow.utils import safe_cache

Reader = Callable[[str, str], DataFrame]
Writer = Callable[[DataFrame, str, str, str], None]


# --------------------------------------------------------------------------
# Local backend (Parquet on disk) - for development and CI
# --------------------------------------------------------------------------
class LocalLake:
    def __init__(self, spark: SparkSession, root: str):
        self.spark, self.root = spark, root

    def path(self, layer, name):
        return os.path.join(self.root, layer, name)

    def read(self, layer: str, name: str) -> DataFrame:
        return self.spark.read.parquet(self.path(layer, name))

    def exists(self, layer, name) -> bool:
        return os.path.exists(self.path(layer, name))

    def write(self, df: DataFrame, layer: str, name: str, mode: str = "overwrite") -> None:
        df.write.mode(mode).parquet(self.path(layer, name))


def ingest_bronze_local(spark: SparkSession, lake: LocalLake, landing: str) -> dict[str, int]:
    """Local stand-in for Auto Loader: load every landed file, keep everything as raw strings."""
    counts = {}
    for src, fmt in SOURCES.items():
        files = sorted(glob.glob(os.path.join(landing, src, "*", f"*.{fmt}")))
        if not files:
            continue
        if fmt == "csv":
            # CSV headers drift over time (new columns), so union by name in pandas
            frames = [pd.read_csv(f, dtype=str, keep_default_na=False, na_values=[""]).assign(_source_file=f)
                      for f in files]
            pdf = pd.concat(frames, ignore_index=True)
            pdf = pdf.astype(object).where(pdf.notna(), None)
            df = spark.createDataFrame(pdf)
        else:
            df = (spark.read.option("primitivesAsString", "true").json(files)
                  .withColumn("_source_file", F.col("_metadata.file_path")))
        df = df.withColumn("_ingested_at", F.current_timestamp())
        lake.write(df, BRONZE, src)
        counts[src] = df.count()
    return counts


def build_silver_local(lake: LocalLake) -> list[dict]:
    metrics: list[dict] = []
    for src in SILVER_ORDER:
        spec = SPECS[src]
        if not lake.exists(BRONZE, src):
            continue
        ctx = {n: lake.read(SILVER, n) for n in spec.needs}
        res = run_silver(lake.read(BRONZE, src), spec, ctx)
        lake.write(res.clean, SILVER, src)
        lake.write(res.quarantine, SILVER, f"quarantine_{src}")
        metrics += res.metrics
    lake.write(build_dim_contact(lake.read(BRONZE, "contacts_cdc")), SILVER, "dim_contact")
    lake.write(build_identity_map(lake.read(SILVER, "email_events")), SILVER, "identity_map")
    return metrics


# --------------------------------------------------------------------------
# Gold (identical on both backends)
# --------------------------------------------------------------------------
def build_gold(read: Reader, write: Writer) -> dict[str, DataFrame]:
    s = lambda n: read(SILVER, n)  # noqa: E731
    ads, tx, events = s("ads_daily"), s("transactions"), s("email_events")
    sessions, conv, market = s("web_sessions"), s("web_conversions"), s("market_index")
    dim, ident = s("dim_contact"), s("identity_map")
    ident_sess = safe_cache(G.identified_sessions(sessions, ident))

    tables = {
        "channel_daily": G.channel_daily(ads, sessions, conv),
        "email_campaign_performance": G.email_campaign_performance(s("email_campaigns"), events, tx),
        "fund_flows_daily": G.fund_flows_daily(tx),
        "mmm_weekly": G.mmm_weekly(ads, tx, events, market, sessions),
        "funnel_monthly": G.funnel_monthly(dim, events, ident_sess, conv, tx),
        "attribution": G.attribution(tx, ident_sess),
        "contact_engagement": G.contact_engagement(dim, events, ident_sess, conv, tx),
    }
    for name, df in tables.items():
        write(df, GOLD, name, "overwrite")
    return tables


def metrics_df(spark: SparkSession, metrics: list[dict], run_id: str | None = None) -> DataFrame:
    run_id = run_id or uuid.uuid4().hex[:12]
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [{**m, "run_id": run_id, "run_ts": now} for m in metrics]
    return spark.createDataFrame(pd.DataFrame(rows, columns=[
        "run_id", "run_ts", "table", "rule", "action", "failed_rows", "total_rows", "description"]))


def write_dq(lake_write: Writer, spark, metrics, run_id=None):
    lake_write(metrics_df(spark, metrics, run_id), OPS, "dq_results", "append")
