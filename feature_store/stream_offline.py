"""Offline directory of the `sku_return_24h` stream feature (part files the offline PyFlink job appends).

Feast FileSource reads the whole directory; an empty directory has no schema, so the DAG creates a 0-row part first.
"""

import os

import pyarrow as pa
import pyarrow.parquet as pq
import s3fs

SCHEMA = pa.schema(
    [
        ("seller_sku", pa.string()),
        ("event_timestamp", pa.timestamp("us", tz="UTC")),
        ("approved_returns_24h", pa.int64()),
    ]
)


def ensure_offline_file(path):
    """Write a 0-row part with the right schema if the directory has no part yet (real S3 via IAM, or MinIO)."""
    fs = s3fs.S3FileSystem(endpoint_url=os.environ.get("FEAST_S3_ENDPOINT_URL"))
    key = path.removeprefix("s3://").rstrip("/")
    if not fs.glob(f"{key}/part-*.parquet"):
        pq.write_table(SCHEMA.empty_table(), f"{key}/part-0-0-0.parquet", filesystem=fs)
