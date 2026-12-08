"""Generate synthetic landing data.

Two modes:
  backfill  - write every day from --start to --end (run once to create history)
  next_day  - write only the day after the last one delivered, simulating a new
              daily file drop from each source system. Schedule this before the
              pipeline to watch incremental loading work.

On Databricks, --out should be a Unity Catalog volume path, e.g.
/Volumes/inflow/landing/raw
"""
from __future__ import annotations

import argparse
import os
from datetime import date, timedelta

from inflow.generator.simulate import generate

STATE_FILE = "_state/last_generated.txt"


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True)
    p.add_argument("--start", default="2024-11-04")
    p.add_argument("--end", default="2026-11-01")
    p.add_argument("--mode", choices=["backfill", "next_day"], default="backfill")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--no-issues", action="store_true", help="generate clean data (no injected problems)")
    a = p.parse_args(argv)

    start = date.fromisoformat(a.start)
    state_path = os.path.join(a.out, STATE_FILE)
    if a.mode == "backfill":
        end, write_from = date.fromisoformat(a.end), start
    else:
        if not os.path.exists(state_path):
            raise SystemExit("No state file found - run a backfill first.")
        last = date.fromisoformat(open(state_path).read().strip())
        end = write_from = last + timedelta(days=1)

    print(f"Generating {write_from} -> {end} into {a.out}")
    counts = generate(a.out, start, end, write_from=write_from, seed=a.seed, inject=not a.no_issues)
    os.makedirs(os.path.dirname(state_path), exist_ok=True)
    with open(state_path, "w") as f:
        f.write(end.isoformat())
    for k, v in counts.items():
        print(f"  {k:<16} {v:>9,} rows")


if __name__ == "__main__":
    main()
