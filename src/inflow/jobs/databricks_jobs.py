"""Databricks job entry points (packaged in the wheel, run on serverless or job clusters).

    setup         create schemas, the landing volume and ops tables
    ingest_bronze Auto Loader: new files in the landing volume -> bronze Delta tables
    build_silver  incremental: only bronze rows newer than the last watermark are
                  cleaned, checked and MERGEd into silver; bad rows go to quarantine
    build_gold    rebuild the gold tables from silver

Every entry point takes --catalog (default "inflow").
"""
from __future__ import annotations

import argparse
import os
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from inflow.config import BRONZE, GOLD, OPS, SILVER, SOURCES, table
from inflow.pipeline import build_gold as _build_gold
from inflow.pipeline import metrics_df
from inflow.transforms.silver import SILVER_ORDER, SPECS, build_dim_contact, build_identity_map, run_silver

# Auto Loader schema hints: keep nested JSON as typed structs, everything else raw strings
SCHEMA_HINTS = {
    "web_sessions": "trafficSource STRUCT<source:STRING, medium:STRING, campaign:STRING>, "
                    "device STRUCT<category:STRING, userAgent:STRING>",
}


def _args(extra=()):
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", default="inflow")
    for name, default in extra:
        p.add_argument(f"--{name}", default=default)
    a = p.parse_args()
    os.environ["INFLOW_CATALOG"] = a.catalog
    return a


def _spark() -> SparkSession:
    return SparkSession.builder.getOrCreate()


def _volume_root(catalog: str) -> str:
    return f"/Volumes/{catalog}/landing"


# --------------------------------------------------------------------------
def setup():
    a = _args([("create_catalog", "false")])
    spark = _spark()
    if a.create_catalog.lower() == "true":
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {a.catalog}")
    for schema in ("landing", BRONZE, SILVER, GOLD, OPS):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {a.catalog}.{schema}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {a.catalog}.landing.raw")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {a.catalog}.landing.checkpoints")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {table(OPS, 'watermarks')}
                  (source STRING, last_ingested_at TIMESTAMP, updated_at TIMESTAMP)""")
    print(f"Catalog {a.catalog} ready. Landing volume: {_volume_root(a.catalog)}/raw")


# --------------------------------------------------------------------------
def _rows_ingested(query) -> str:
    """Rows the finished availableNow stream wrote, or '?' if progress isn't available."""
    try:
        total = 0
        for p in query.recentProgress:
            total += p["numInputRows"] if isinstance(p, dict) else p.numInputRows
        return f"{total:,}"
    except Exception:  # noqa: BLE001 - progress reporting must never fail the load
        return "?"


def ingest_bronze():
    a = _args()
    spark = _spark()
    raw, ckpt = f"{_volume_root(a.catalog)}/raw", f"{_volume_root(a.catalog)}/checkpoints"
    for src, fmt in SOURCES.items():
        reader = (spark.readStream.format("cloudFiles")
                  .option("cloudFiles.format", fmt)
                  .option("cloudFiles.schemaLocation", f"{ckpt}/schemas/{src}")
                  .option("cloudFiles.inferColumnTypes", "false")       # bronze stays raw strings
                  .option("cloudFiles.schemaEvolutionMode", "rescue")   # new columns -> _rescued_data
                  .option("pathGlobFilter", f"*.{fmt}"))
        if fmt == "csv":
            reader = reader.option("header", "true")
        if src in SCHEMA_HINTS:
            reader = reader.option("cloudFiles.schemaHints", SCHEMA_HINTS[src])
        q = (reader.load(f"{raw}/{src}/")
             .withColumn("_source_file", F.col("_metadata.file_path"))
             .withColumn("_ingested_at", F.current_timestamp())
             .writeStream
             .option("checkpointLocation", f"{ckpt}/bronze/{src}")
             .option("mergeSchema", "true")
             .trigger(availableNow=True)
             .toTable(table(BRONZE, src)))
        q.awaitTermination()
        print(f"bronze.{src}: {_rows_ingested(q)} new rows")


# --------------------------------------------------------------------------
def _merge(spark: SparkSession, df: DataFrame, target: str, keys: list[str]) -> None:
    if not spark.catalog.tableExists(target):
        df.write.saveAsTable(target)
        return
    view = f"src_{uuid.uuid4().hex[:8]}"
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    spark.sql(f"MERGE INTO {target} t USING {view} s ON {on} "
              f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")


def _watermark(spark, src):
    row = (spark.table(table(OPS, "watermarks")).filter(F.col("source") == src)
           .agg(F.max("last_ingested_at")).collect()[0][0])
    return row


def build_silver():
    _args()
    spark = _spark()
    run_id = uuid.uuid4().hex[:12]
    metrics: list[dict] = []
    for src in SILVER_ORDER:
        spec = SPECS[src]
        if not spark.catalog.tableExists(table(BRONZE, src)):
            continue
        bronze = spark.table(table(BRONZE, src))
        wm = _watermark(spark, src)
        if wm is not None:
            bronze = bronze.filter(F.col("_ingested_at") > F.lit(wm))
        new_max = bronze.agg(F.max("_ingested_at")).collect()[0][0]
        if new_max is None:
            print(f"silver.{src}: no new data")
            continue
        ctx = {n: spark.table(table(SILVER, n)) for n in spec.needs}
        res = run_silver(bronze, spec, ctx)
        _merge(spark, res.clean, table(SILVER, src), spec.keys)
        (res.quarantine.write.mode("append").option("mergeSchema", "true")
         .saveAsTable(table(SILVER, f"quarantine_{src}")))
        metrics += res.metrics
        spark.createDataFrame([(src, new_max)], "source STRING, last_ingested_at TIMESTAMP") \
             .withColumn("updated_at", F.current_timestamp()) \
             .write.mode("append").saveAsTable(table(OPS, "watermarks"))
        print(f"silver.{src}: merged batch up to {new_max}")

    # Small dimensions are rebuilt in full each run (cheap and always consistent)
    build_dim_contact(spark.table(table(BRONZE, "contacts_cdc"))) \
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table(SILVER, "dim_contact"))
    build_identity_map(spark.table(table(SILVER, "email_events"))) \
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table(SILVER, "identity_map"))
    if metrics:
        metrics_df(spark, metrics, run_id).write.mode("append").saveAsTable(table(OPS, "dq_results"))
    failed = [m for m in metrics if m["failed_rows"] and m["action"] == "quarantine"]
    for m in failed:
        print(f"  DQ {m['table']}.{m['rule']}: {m['failed_rows']} of {m['total_rows']} rows quarantined")


# --------------------------------------------------------------------------
def build_gold():
    _args()
    spark = _spark()

    def read(layer, name):
        return spark.table(table(layer, name))

    def write(df, layer, name, mode="overwrite"):
        df.write.mode(mode).option("overwriteSchema", "true").saveAsTable(table(layer, name))

    for name in _build_gold(read, write):
        print(f"gold.{name}: rebuilt")
