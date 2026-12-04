"""Bronze Amazon Validate reads the source root it is given (S3 on AWS)."""

import sys
from types import ModuleType, SimpleNamespace

# The test venv has no pyspark: build a fake module just good enough for the job to import.
_sql = ModuleType("pyspark.sql")
_sql.SparkSession = SimpleNamespace(builder=None)
_sql.DataFrame = object
_sql.functions = ModuleType("pyspark.sql.functions")
sys.modules.setdefault("pyspark", ModuleType("pyspark"))
sys.modules.setdefault("pyspark.sql", _sql)
sys.modules.setdefault("pyspark.sql.functions", _sql.functions)

from spark_jobs.bronze import validate_order_snapshots as validate  # noqa: E402


def test_validate_reads_amazon_source_from_flag():
    """Validate Amazon counts exactly the source passed in (S3 on AWS); the default is still the local mount."""
    assert validate.parse_args(["--channel", "amazon", "--table", "t", "--run-id", "r"]).source == (
        validate.AMAZON_SOURCE
    )
    s3 = "s3a://raw/order_snapshots/source-exports/channel=amazon/dataset=orders"
    args = validate.parse_args(
        ["--channel", "amazon", "--table", "t", "--run-id", "r", "--source", s3]
    )
    read = []
    spark = SimpleNamespace(
        read=SimpleNamespace(text=lambda p: read.append(p) or SimpleNamespace(count=lambda: 7))
    )
    assert validate.amazon_source_rows(spark, 0, None, args.source) == 7
    assert read == [s3]
