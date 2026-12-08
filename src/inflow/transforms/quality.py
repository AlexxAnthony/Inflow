"""A small, declarative data-quality framework.

Each Rule is a SQL expression that is TRUE for a valid row. apply_rules splits a
DataFrame into clean rows and quarantined rows (with the reasons attached) and
returns per-rule failure counts for the ops.dq_results table.

Rules with action="warn" are counted but the rows still pass through.
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from inflow.utils import safe_cache


@dataclass(frozen=True)
class Rule:
    name: str
    valid_if: str          # Spark SQL expression, TRUE when the row is OK
    action: str = "quarantine"   # "quarantine" or "warn"
    description: str = ""


@dataclass
class QualityResult:
    clean: DataFrame
    quarantine: DataFrame
    metrics: list[dict]


def apply_rules(df: DataFrame, rules: list[Rule], table: str) -> QualityResult:
    flagged = df
    fail_cols = []
    for r in rules:
        c = f"__fail_{r.name}"
        flagged = flagged.withColumn(c, ~F.coalesce(F.expr(r.valid_if), F.lit(False)))
        fail_cols.append((r, c))

    q_reasons = [F.when(F.col(c), F.lit(r.name)) for r, c in fail_cols if r.action == "quarantine"]
    flagged = safe_cache(flagged.withColumn(
        "_dq_reasons",
        F.array_compact(F.array(*q_reasons)) if q_reasons else F.array().cast("array<string>"),
    ))

    agg = flagged.agg(
        F.count(F.lit(1)).alias("__total"),
        *[F.sum(F.col(c).cast("int")).alias(c) for _, c in fail_cols],
    ).collect()[0]
    total = agg["__total"]
    metrics = [{"table": table, "rule": r.name, "action": r.action,
                "failed_rows": int(agg[c] or 0), "total_rows": int(total),
                "description": r.description} for r, c in fail_cols]

    drop = [c for _, c in fail_cols]
    clean = flagged.filter(F.size("_dq_reasons") == 0).drop(*drop, "_dq_reasons")
    quarantine = (flagged.filter(F.size("_dq_reasons") > 0).drop(*drop)
                  .withColumn("_quarantined_at", F.current_timestamp()))
    return QualityResult(clean, quarantine, metrics)
