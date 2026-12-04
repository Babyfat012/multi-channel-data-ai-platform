"""On-demand drift demo behind the AWS evidence of 2026-10-31 (Job infra/k8s/ml/drift-job.yaml).

Slices ONE training_lines file into (reference, current) pairs and runs `ml.drift.check` on DEMO_COLUMNS, which
are NOT model inputs (seller_sku is not a feature, label is the target). The real monitor is ml/drift.py.
Run: `python -m scripts.evidence.drift_demo --reference <parquet> [--shift-channel <channel>] --out out/drift`.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd

from ml.drift import THRESHOLDS, check

DEMO_COLUMNS = ["seller_sku", "label"]
# seller_sku has ~100 values: sampling noise of ~1,000 rows alone gives a distance of ~0.14, hence 0.2.
DEMO_THRESHOLDS = {**THRESHOLDS, "seller_sku": 0.2}


def comparisons(frame: pd.DataFrame, reference_days: int, shift_channel: str | None = None) -> dict:
    """(reference, current) pairs: `stable` = first N days vs the rest; `channel_shift` = first N days vs
    the rest of one Channel only (order mix shifting to one Marketplace)."""
    day = pd.to_datetime(frame["event_timestamp"], utc=True).dt.normalize()
    boundary = day.min() + pd.Timedelta(days=reference_days)
    reference, later = frame[day < boundary], frame[day >= boundary]
    pairs = {"stable": (reference, later)}
    if shift_channel:
        current = later[later["channel"] == shift_channel]
        if current.empty:
            raise ValueError(f"no rows for Channel {shift_channel!r} after the reference boundary")
        pairs["channel_shift"] = (reference, current)
    return pairs


def main(argv=None):
    """Comparisons: stable and Channel shift (if given)."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--reference", required=True, help="Parquet training_lines (local or s3://)"
    )
    parser.add_argument("--reference-days", type=int, default=30)
    parser.add_argument(
        "--shift-channel", help="e.g. shopee: the current batch holds one Channel only"
    )
    parser.add_argument("--out", type=Path, default=Path("out/drift"))
    args = parser.parse_args(argv)
    frame = pd.read_parquet(args.reference)
    pairs = comparisons(frame, args.reference_days, args.shift_channel)
    results = {
        name: {
            "reference_rows": len(ref),
            "current_rows": len(cur),
            **check(ref, cur, args.out / f"{name}.html", DEMO_COLUMNS, thresholds=DEMO_THRESHOLDS),
        }
        for name, (ref, cur) in pairs.items()
    }
    (args.out / "summary.json").write_text(json.dumps(results, indent=2))
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
