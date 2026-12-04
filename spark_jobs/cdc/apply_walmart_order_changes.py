"""Apply the Walmart change events in Bronze to `bronze.walmart_orders`: the rows `walmart.orders` holds now.

Runs after the gate (validate_walmart_order_changes.py) has proven Bronze holds every Kafka event. Reads only the
current Kafka incarnation (`source_epoch`): a recreated topic starts with a new Debezium snapshot of the whole
table, so mixing in an older incarnation would count rows twice.

Checks, including the Bronze data contract (sim-native-v1/walmart), run BEFORE the write: on a failure the job raises and `walmart_orders` keeps the last complete version,
which Silver then reads (dags/dp1_walmart_cdc.py). Output columns are those the JDBC Bronze job wrote, so the
Silver job is unchanged.

ponytail: rebuilds from every event each night; switch to an incremental MERGE when that gets slow.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import uuid

from pyspark.sql import functions as F

from spark_jobs.lib.assertion_result import contract_schema_urn, emit
from spark_jobs.lib.cdc_offsets import capture_kafka_boundary
from spark_jobs.lib.iceberg_session import CATALOG, build_spark
from spark_jobs.lib.snapshot_contracts import (
    channel_contracts,
    contract_aggregates,
    failure,
    type_errors,
    with_contract,
)
from spark_jobs.lib.walmart_changes import current_rows, net_rows, problems

IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
SOURCE_TABLE = "walmart.orders"


def main(argv: list[str] | None = None) -> int:
    """Rebuild the current Walmart orders from the change events, refusing a broken result."""
    parser = argparse.ArgumentParser(
        description="Apply Walmart CDC events to bronze.walmart_orders"
    )
    parser.add_argument(
        "--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    )
    parser.add_argument(
        "--topic", default=os.environ.get("KAFKA_TOPIC", "platform_cdc.walmart.orders")
    )
    parser.add_argument("--changes-table", default="walmart_order_changes")
    parser.add_argument("--table", default="walmart_orders")
    parser.add_argument("--run-id", default="")
    args = parser.parse_args(argv)
    for name in (args.changes_table, args.table):
        if not IDENTIFIER.fullmatch(name):
            parser.error(f"Invalid table name: {name!r}")
    run_id = args.run_id or str(uuid.uuid4())

    spark = build_spark("apply-walmart-changes", shuffle_partitions=8)
    try:
        boundary = capture_kafka_boundary(spark, args.bootstrap, args.topic)
        if len(boundary["starting_offsets"]) != 1:
            # Debezium gives keyless rows no partition affinity: across partitions a delete can commit before
            # its insert. setup_order_snapshots_debezium.py creates the topic with one partition.
            raise ValueError(f"{args.topic} must have exactly one partition")
        epoch = boundary["cluster_id"] + "/" + boundary["topic_id"]
        changes = spark.table(f"{CATALOG}.bronze.{args.changes_table}").filter(
            (F.col("source_epoch") == epoch) & (F.col("topic") == args.topic)
        )
        net = net_rows(changes).persist()
        found = problems(net)
        rows = int(net.agg(F.sum(F.when(F.col("net") > 0, F.col("net")))).first()[0] or 0)
        found["empty"] = int(rows == 0)
        target = f"{CATALOG}.bronze.{args.table}"
        print(
            f"epoch={epoch}, current rows={rows:,}, "
            + ", ".join(f"{k}={v:,}" for k, v in found.items())
        )
        failed = [name for name, count in found.items() if count]
        emit(
            target,
            not failed,
            {"rows": rows, **found},
            "Change events of the current Kafka incarnation net to a non-empty table; no row removed more "
            "often than added; every row has its columns and a payload whose purchaseOrderId matches",
        )
        registry = channel_contracts(channel="walmart")
        checked = with_contract(current_rows(net), "walmart", "raw_payload", registry)
        result = checked.agg(*contract_aggregates()).first()
        contract_rows = int(result["contract_rows"] or 0)
        typed = type_errors(checked, registry)
        contract_error = failure(contract_rows, result["contract_examples"], typed)
        emit(
            target,
            contract_error is None,
            {"contract_rows": contract_rows, "type_errors": len(typed)},
            "Every payload matches its sim-native-v1/walmart JSON Schema version (contracts/registry.json)",
            urn=contract_schema_urn("walmart"),
        )
        if contract_error:
            failed.append(contract_error)
        if failed:
            raise ValueError(f"Not applied, {target} keeps its last version: " + "; ".join(failed))

        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.bronze")
        (
            current_rows(net)
            .withColumn("source_table", F.lit(SOURCE_TABLE))
            .withColumn("ingested_at", F.current_timestamp())
            .withColumn("run_id", F.lit(run_id))
            .writeTo(target)
            .partitionedBy(F.days("fetched_at"))
            .createOrReplace()
        )
        written = spark.table(target).count()
        if written != rows:
            raise ValueError(f"{target} has {written:,} rows after the write, expected {rows:,}")
        print(f"Applied: {target} = {written:,} rows")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
