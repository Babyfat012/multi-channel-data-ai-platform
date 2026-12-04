"""Validate the Silver output of the DP2 stage after Spark writes the Iceberg table.

Bronze is Orders (duplicates kept), Silver is Order Lines, so row counts are not compared. The job checks
every distinct Bronze Order reaches Silver (no Order lost in parsing), keys are unique, essential columns
have values, and every row belongs to the right Airflow run.
"""

from __future__ import annotations

import argparse
import re
import sys

from pyspark.sql import functions as F

from spark_jobs.lib.assertion_result import emit
from spark_jobs.lib.iceberg_session import CATALOG, build_spark

IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
RULES = {
    "amazon": {
        # Order id in Bronze (both Amazon shapes) and in Silver.
        "bronze_order": lambda: F.coalesce(
            F.get_json_object("payload", "$.AmazonOrderId"),
            F.get_json_object("payload", "$.orderId"),
        ),
        "silver_order": ("order_id",),
        "keys": ("order_id", "order_item_id"),
        "required": (
            "order_id",
            "order_item_id",
            "created_at",
            "order_status",
            "seller_sku",
            "line_net_amount",
            "export_date",
            "source_file",
            "schema_form",
            "processed_at",
            "run_id",
        ),
    },
    "walmart": {
        # purchase_order_id alone once collided between two Orders: the Order is the pair.
        "bronze_order": lambda: F.struct(
            F.get_json_object("raw_payload", "$.purchaseOrderId"),
            F.get_json_object("raw_payload", "$.customerOrderId"),
        ),
        "silver_order": ("purchase_order_id", "customer_order_id"),
        "keys": ("purchase_order_id", "customer_order_id", "line_number"),
        "required": (
            "purchase_order_id",
            "customer_order_id",
            "line_number",
            "created_at",
            "order_status",
            "sku",
            "line_net_amount",
            "source_table",
            "fetched_at",
            "processed_at",
            "run_id",
        ),
    },
}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Read the Channel name, source/target tables and run id from Airflow."""
    parser = argparse.ArgumentParser(description="Validate Silver Order Line")
    parser.add_argument("--channel", choices=RULES, required=True)
    parser.add_argument("--source-table", required=True)
    parser.add_argument("--table", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    for name in (args.source_table, args.table):
        if not IDENTIFIER.fullmatch(name):
            parser.error(f"Invalid table name: {name!r}")
    return args


def main(argv: list[str] | None = None) -> int:
    """Read Bronze/Silver and return an error code when any condition fails."""
    args = parse_args(argv)
    rule = RULES[args.channel]
    source = f"{CATALOG}.bronze.{args.source_table}"
    target = f"{CATALOG}.silver.{args.table}"
    spark = build_spark(f"validate-silver-{args.channel}")
    try:
        bronze = spark.table(source)
        silver = spark.table(target)
        missing = sorted(set(rule["required"]) - set(silver.columns))
        if missing:
            raise ValueError(f"{target} is missing columns: {missing}")

        source_orders = bronze.select(rule["bronze_order"]()).distinct().count()
        silver_orders = silver.select(*rule["silver_order"]).distinct().count()
        bad_value = F.lit(False)
        for column in rule["required"]:
            bad_value = bad_value | F.col(column).isNull()
        bad_value = bad_value | (F.col("run_id") != args.run_id)
        if args.channel == "amazon":
            bad_value = bad_value | ~F.col("schema_form").isin("v0", "2026")

        counts = silver.agg(
            F.count("*").alias("rows"),
            F.sum(F.when(bad_value, 1).otherwise(0)).alias("invalid_rows"),
        ).first()
        target_count = counts["rows"]
        invalid_count = counts["invalid_rows"] or 0
        duplicate_groups = (
            silver.groupBy(*rule["keys"]).count().filter(F.col("count") > 1).limit(1).count()
        )

        print(f"source Bronze             = {source}")
        print(f"target Silver             = {target}")
        print(f"run_id                    = {args.run_id}")
        print(f"source Orders unique      = {source_orders:,}")
        print(f"Silver Orders unique      = {silver_orders:,}")
        print(f"Order Line Silver         = {target_count:,}")
        print(f"invalid rows              = {invalid_count:,}")
        print(f"duplicate Order Line keys = {bool(duplicate_groups)}")

        errors = []
        if source_orders == 0 or silver_orders != source_orders:
            errors.append(
                "Silver distinct Orders differ from Bronze distinct Orders, or source empty"
            )
        if invalid_count:
            errors.append(f"{invalid_count:,} rows with missing values or wrong run_id/schema")
        if duplicate_groups:
            errors.append("Order Line keys still duplicated")
        emit(
            target,
            not errors,
            {
                "source_orders": source_orders,
                "silver_orders": silver_orders,
                "dataset_rows": target_count,
                "invalid_rows": invalid_count,
                "duplicate_keys": int(bool(duplicate_groups)),
            },
            "Silver distinct Orders = Bronze distinct Orders; required columns, run_id and keys valid; no duplicate keys",
        )
        if errors:
            raise ValueError("Silver validate failed: " + "; ".join(errors))
        print("Silver validate: PASS")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
