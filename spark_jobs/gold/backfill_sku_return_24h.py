"""Gold → history of the stream feature `approved_returns_24h` (Parquet), so training has it before the Kafka replay starts.

Flink only computes the windows of the Returns it receives (the replay covers a few days before the Cutoff); this
job writes the earlier windows with the same definition, into `<offline dir>/backfill/` (overwritten, so a rerun does not
duplicate rows). Feast reads the whole offline directory, Flink parts and backfill together. Pass `--until` = the start of
the replay window, so the two never write the same window.

    spark-submit spark_jobs/gold/backfill_sku_return_24h.py --since 2025-12-01T00:00:00Z \
      --until 2026-10-10T00:00:00Z --output s3a://platform/feature-store/sku_return_24h/backfill
"""

from __future__ import annotations

import argparse
import sys

from spark_jobs.lib.iceberg_session import CATALOG, build_spark
from spark_jobs.lib.order_snapshot_ml import sku_return_24h


def main(argv=None):
    """Read Gold, write the windows as Parquet and print the row count."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--since", required=True, help="first window end kept (exclusive)")
    parser.add_argument("--until", required=True, help="last window end kept = start of the replay")
    parser.add_argument(
        "--output", required=True, help="e.g. s3a://platform/feature-store/sku_return_24h/backfill"
    )
    parser.add_argument("--fact-table", default="fact_order_lines_dp2")
    parser.add_argument("--labels-table", default="labels_order_line_return_dp3")
    args = parser.parse_args(argv)
    spark = build_spark("backfill-sku-return-24h", shuffle_partitions=64)
    # Same Parquet types as the Flink parts (timestamp[us, UTC]); Spark's default INT96 would not merge with them.
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    try:
        fact = spark.table(f"{CATALOG}.gold.{args.fact_table}")
        labels = spark.table(f"{CATALOG}.gold.{args.labels_table}")
        rows = sku_return_24h(fact, labels, args.since, args.until)
        rows.coalesce(1).write.mode("overwrite").parquet(args.output)
        print(f"wrote {spark.read.parquet(args.output).count()} rows to {args.output}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
