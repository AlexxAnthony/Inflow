"""Small helpers."""
from __future__ import annotations

from pyspark.sql import DataFrame


def safe_cache(df: DataFrame) -> DataFrame:
    """Cache where supported. Databricks serverless doesn't allow caching, so skip it there."""
    try:
        return df.cache()
    except Exception:  # noqa: BLE001
        return df
