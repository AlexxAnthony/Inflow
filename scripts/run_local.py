"""Run the whole pipeline on your laptop (no Azure needed).

    python scripts/run_local.py                 # 2 years of data
    python scripts/run_local.py --end 2025-03-31 --fresh

Generates landing data (if missing), then bronze -> silver -> gold as Parquet
under data/lake, and exports every gold table to data/gold_csv so you can open
them in Power BI Desktop straight away.
"""
from __future__ import annotations

import argparse
import os
import shutil
import sys
import time
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from pyspark.sql import SparkSession  # noqa: E402

from inflow.config import GOLD, OPS  # noqa: E402
from inflow.generator.simulate import generate  # noqa: E402
from inflow.pipeline import LocalLake, build_gold, build_silver_local, ingest_bronze_local, write_dq  # noqa: E402


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", default=os.path.join(ROOT, "data"))
    p.add_argument("--start", default="2024-11-04")
    p.add_argument("--end", default="2026-11-01")
    p.add_argument("--fresh", action="store_true", help="delete existing data first")
    a = p.parse_args()

    landing, lake_root = os.path.join(a.data, "landing"), os.path.join(a.data, "lake")
    if a.fresh:
        shutil.rmtree(a.data, ignore_errors=True)

    t0 = time.time()
    if not os.path.exists(landing):
        print("1/4 Generating synthetic landing data")
        generate(landing, date.fromisoformat(a.start), date.fromisoformat(a.end))
    else:
        print("1/4 Landing data already exists - skipping generation")

    spark = (SparkSession.builder.master("local[*]").appName("inflow-local")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.driver.memory", "4g")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    lake = LocalLake(spark, lake_root)
    shutil.rmtree(lake_root, ignore_errors=True)

    print("2/4 Bronze")
    for k, v in ingest_bronze_local(spark, lake, landing).items():
        print(f"     {k:<18}{v:>10,}")

    print("3/4 Silver + data quality")
    metrics = build_silver_local(lake)
    write_dq(lake.write, spark, metrics)
    for m in metrics:
        if m["failed_rows"]:
            print(f"     {m['table']:<18}{m['rule']:<24}{m['action']:<11}{m['failed_rows']:>8,} of {m['total_rows']:,}")

    print("4/4 Gold")
    tables = build_gold(lake.read, lake.write)
    out_csv = os.path.join(a.data, "gold_csv")
    os.makedirs(out_csv, exist_ok=True)
    for name in list(tables) + ["dq_results"]:
        layer = OPS if name == "dq_results" else GOLD
        pdf = lake.read(layer, name).toPandas()
        pdf.to_csv(os.path.join(out_csv, f"{name}.csv"), index=False)
        print(f"     {name:<28}{len(pdf):>8,} rows")
    print(f"Done in {time.time() - t0:.0f}s. Gold CSVs in {out_csv}")


if __name__ == "__main__":
    main()
