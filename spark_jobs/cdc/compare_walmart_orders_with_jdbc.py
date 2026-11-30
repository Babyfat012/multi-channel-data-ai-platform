"""One-off cutover proof: `bronze.walmart_orders` (rebuilt from CDC) holds exactly the rows the JDBC copy holds.

Compares the source columns as a multiset (identical rows may repeat), both directions. Run by hand once, with no
`load-postgres --append-day` between the JDBC copy and the CDC apply, after:

    spark-submit ... bronze/ingest_walmart_order_snapshots.py --table raw_walmart_orders_jdbc   (old path)
    spark-submit ... cdc/apply_walmart_order_changes.py                                          (new path)
    spark-submit ... cdc/compare_walmart_orders_with_jdbc.py --jdbc-table raw_walmart_orders_jdbc
"""

from __future__ import annotations

import argparse
import sys

from spark_jobs.lib.iceberg_session import CATALOG, build_spark
from spark_jobs.lib.walmart_changes import KEY


def main(argv: list[str] | None = None) -> int:
    """Print both one-sided differences; exit 1 unless both are empty."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--cdc-table", default="walmart_orders")
    parser.add_argument("--jdbc-table", default="raw_walmart_orders_jdbc")
    args = parser.parse_args(argv)

    spark = build_spark("compare-walmart-cdc-jdbc", shuffle_partitions=8)
    try:
        cdc = spark.table(f"{CATALOG}.bronze.{args.cdc_table}").select(*KEY)
        jdbc = spark.table(f"{CATALOG}.bronze.{args.jdbc_table}").select(*KEY)
        counts = {
            "cdc_rows": cdc.count(),
            "jdbc_rows": jdbc.count(),
            "only_in_cdc": cdc.exceptAll(jdbc).count(),
            "only_in_jdbc": jdbc.exceptAll(cdc).count(),
        }
        print(", ".join(f"{k}={v:,}" for k, v in counts.items()))
        same = counts["only_in_cdc"] == counts["only_in_jdbc"] == 0
        print("SAME ROWS" if same else "DIFFERENT")
        return 0 if same else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
