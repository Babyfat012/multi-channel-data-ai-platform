"""ML Platform: Gold → offline Parquet/training set → load/reconcile a separate batch release, then publish.

Feature definitions are registered by the Jenkins `feature-repo` job (`feast plan` → `feast apply`) when
feature_store/ changes, not on every new batch: it calls `run_feast` below inside the Airflow container.

`end` is a SIMULATED point in time (default = Gold Cutoff), not wall-clock time: on every run the
Publisher picks the latest snapshot per SKU up to end; the active release keeps serving while the new one loads.
"""

from __future__ import annotations

import logging
import os
import shutil
import subprocess
import tempfile
from datetime import datetime, timezone

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from platform_datasets import GOLD_LABELS
from platform_spark_operator import PlatformSparkSubmitOperator

log = logging.getLogger(__name__)

FEAST = "/home/airflow/feast-venv/bin/feast"
FEAST_PYTHON = "/home/airflow/feast-venv/bin/python"
ENSURE_24H = (
    "import os; from stream_offline import ensure_offline_file; "
    "ensure_offline_file(os.environ['FEAST_SKU_RETURN_24H_PATH'])"
)
REPO = "/opt/feature_store"
# Cutoff: the simulated "now" of the ML exports (Airflow Variable platform_ml_cutoff).
CUTOFF = "{{ var.value.platform_ml_cutoff }}"
# Spark writes via s3a://, Feast reads the same location via s3://.
SPARK_ROOT = "{{ var.value.platform_feast_root | replace('s3://', 's3a://') }}"
SPARK_OUTPUT = SPARK_ROOT + "/sku_daily"
# Same Gold fact table DP2 writes and DP3/DP4 read.
FACT_TABLE = ["--fact-table", "{{ var.value.platform_gold_fact_table }}"]


def run_feast(*args, **context):
    """Run the Feast CLI on a copy of the repo (mounted read-only), with credentials fetched at run time."""
    # Airflow passes its context as keywords; never name one (e.g. `params=`) in the signature: it clashes with *args.
    root = Variable.get("platform_feast_root")
    redis = Variable.get("platform_feast_redis")
    if not redis:
        raise ValueError("platform_feast_redis is empty: the online Redis address is not set")
    env = {**os.environ}
    # AWS: real S3 via the EC2 IAM role, no keys, no custom endpoint. Local: MinIO.
    if os.environ.get("PLATFORM_STORAGE", "minio") != "s3":
        minio = BaseHook.get_connection("platform_minio")
        env.update(
            AWS_ACCESS_KEY_ID=minio.login,
            AWS_SECRET_ACCESS_KEY=minio.password,
            FEAST_S3_ENDPOINT_URL=Variable.get("platform_minio_internal_endpoint"),
        )
    env |= {
        "FEAST_REGISTRY": f"{root}/registry.db",
        "FEAST_SKU_DAILY_PATH": f"{root}/sku_daily",
        "FEAST_SKU_RETURN_24H_PATH": f"{root}/sku_return_24h/",
        "FEAST_REDIS": redis,
        "FEAST_PUBLICATION_ROOT": f"{root}/publications",
    }
    with tempfile.TemporaryDirectory() as tmp:
        repo = shutil.copytree(REPO, f"{tmp}/repo")
        # Modules of the repo, run with Feast's Python: the batch publisher and the feature-repo job's check.
        if args[0] in ("publish-batch", "check-online"):
            command = [FEAST_PYTHON, "-m", args[0].replace("-", "_"), *args[1:]]
            subprocess.run(command, cwd=repo, env=env, check=True, timeout=3600)
            return
        if args[0] in ("plan", "apply"):
            # The 24h stream view reads the offline PyFlink job's part directory; before its first part, write a 0-row one.
            subprocess.run(
                [FEAST_PYTHON, "-c", ENSURE_24H], cwd=repo, env=env, check=True, timeout=120
            )
        result = subprocess.run(
            [FEAST, *args], cwd=repo, env=env, capture_output=True, text=True, check=False
        )
    log.info("%s\n%s", result.stdout, result.stderr)
    result.check_returncode()


with DAG(
    dag_id="ml_feature_materialize",
    description="SKU features after each new Gold + labels: Parquet → separate batch → reconcile → publish Redis A/B",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    # Diagram "after each new Gold": every successful dp3_return_labels run, nightly or by hand. Dataset runs use
    # the default end (= Gold Cutoff). Each run copies the active slot into the spare one and materializes only the new
    # window (active cutoff, end]; a candidate that does not reconcile is reloaded in full, so an emptied Redis heals.
    schedule=[GOLD_LABELS],
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    params={
        "end": Param("", type="string", description="Simulated point in time; empty = Gold Cutoff"),
    },
    tags=["platform", "ml-platform", "feature-store"],
) as dag:
    export = PlatformSparkSubmitOperator(
        task_id="export_sku_daily",
        application="/opt/spark_jobs/gold/export_sku_daily_features.py",
        application_args=["--cutoff", CUTOFF, "--output", SPARK_OUTPUT, *FACT_TABLE],
        conn_id="spark_default",
        packages="{{ var.value.platform_spark_packages }},org.apache.hadoop:hadoop-aws:3.3.4",
        driver_memory="1g",
    )
    # Training set (entity df for KFP): labeled lines before the Cutoff + order-time attributes, same label run as the features.
    export_training = PlatformSparkSubmitOperator(
        task_id="export_training_lines",
        application="/opt/spark_jobs/gold/export_training_lines.py",
        application_args=[
            "--cutoff",
            CUTOFF,
            "--output",
            SPARK_ROOT + "/training_lines",
            # 2‰ ≈ 360k lines: the offline Feast PIT join runs pandas in ONE KFP pod; 1% (1.8M) OOMs an 8 GB node.
            "--sample-per-mille",
            "2",
            *FACT_TABLE,
        ],
        conn_id="spark_default",
        packages="{{ var.value.platform_spark_packages }},org.apache.hadoop:hadoop-aws:3.3.4",
        driver_memory="1g",
    )
    materialize = PythonOperator(
        task_id="publish_batch",
        python_callable=run_feast,
        op_args=[
            "publish-batch",
            "--end",
            # Python 3.10 fromisoformat cannot parse the "Z" suffix.
            "{{ (params.end or var.value.platform_ml_cutoff) | replace('Z', '+00:00') }}",
        ],
    )
    export >> export_training >> materialize
