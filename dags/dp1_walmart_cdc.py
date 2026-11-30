"""DP1 Walmart: Debezium change events (Flink-streamed into Bronze) -> `bronze.walmart_orders`.

Walmart's orders live in another department's PostgreSQL; the pipeline never reads it. Debezium streams every
committed change into Kafka, Flink appends each event to `bronze.walmart_order_changes`, and this DAG:

1. check_walmart_cdc_complete: Bronze holds every Kafka event up to now, exactly once (waits up to 10 min for Flink).
2. apply_walmart_changes: rebuilds the rows the source table holds now, refusing a broken result.

A failure leaves `walmart_orders` at its last complete version, so dp_nightly runs this beside its chain, not in
front of it: Silver uses the last complete Walmart orders and the run shows red for someone to look at.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow import DAG
from platform_spark_operator import PlatformSparkSubmitOperator

KAFKA_ARGS = [
    "--bootstrap",
    "{{ conn.platform_kafka.host }}:{{ conn.platform_kafka.port }}",
    "--topic",
    "{{ var.value.platform_dp1_cdc_topic }}",
]
CHANGES_TABLE = "{{ var.value.platform_dp1_cdc_table }}"

with DAG(
    dag_id="dp1_walmart_cdc",
    description="Walmart CDC: every change is in Bronze -> apply changes -> current orders",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["platform", "dp1", "bronze", "cdc"],
) as dag:
    check = PlatformSparkSubmitOperator(
        task_id="check_walmart_cdc_complete",
        runtime_groups=("iceberg", "kafka"),
        application="/opt/spark_jobs/cdc/validate_walmart_order_changes.py",
        application_args=[*KAFKA_ARGS, "--table", CHANGES_TABLE],
        conn_id="spark_default",
        packages="{{ var.value.platform_cdc_spark_packages }}",
        driver_memory="600m",
        # Each try captures new end offsets, so a retry never passes a partial copy: Flink gets ~50 min in all.
        retries=2,
        retry_delay=timedelta(minutes=10),
    )
    apply = PlatformSparkSubmitOperator(
        task_id="apply_walmart_changes",
        runtime_groups=("iceberg", "kafka"),
        application="/opt/spark_jobs/cdc/apply_walmart_order_changes.py",
        application_args=[
            *KAFKA_ARGS,
            "--changes-table",
            CHANGES_TABLE,
            "--table",
            "{{ var.value.platform_dp1_walmart_table }}",
            "--run-id",
            "{{ run_id }}",
        ],
        conn_id="spark_default",
        packages="{{ var.value.platform_cdc_spark_packages }}",
        driver_memory="600m",
    )
    check >> apply
