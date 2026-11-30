"""Applying Debezium events (spark_jobs/lib/walmart_changes.py) on a real local Spark, no Iceberg, no network.

docker run --rm --network none --hostname localhost --tmpfs /tmp:rw,exec -e HOME=/tmp -e SPARK_HOME=/opt/spark \
  -v "$PWD":/w:ro -w /w -e PYTHONPATH=/w:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
  --entrypoint python3 apache/spark:3.5.3-java17 tests/spark/check_walmart_changes.py
"""

from __future__ import annotations

import datetime as dt
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession  # noqa: E402

from spark_jobs.lib.walmart_changes import current_rows, net_rows, problems  # noqa: E402


def row(
    po: str, fetched: str = "2026-01-02T03:04:05.000000Z", payload_po: str | None = None
) -> dict:
    """A source row as Debezium prints it: DATE as days since 1970, JSONB as text."""
    return {
        "purchase_order_id": po,
        "fetched_at": fetched,
        "export_date": 20455,  # 2026-01-02
        "raw_payload": json.dumps({"purchaseOrderId": payload_po or po}),
    }


def event(op: str, before: dict | None = None, after: dict | None = None) -> tuple[str]:
    """One Bronze `event_json` value."""
    return (json.dumps({"op": op, "before": before, "after": after, "source": {"lsn": 1}}),)


def main() -> None:
    """Snapshot, insert, update, delete and duplicates net to the right rows; gaps and bad rows are counted."""
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    a, b, b2 = row("A"), row("B"), row("B", fetched="2026-01-03T00:00:00.000000Z")
    events = [
        event("r", after=a),
        event("r", after=a),  # the source holds two identical rows
        event("c", after=b),
        event("u", before=b, after=b2),
        event("d", before=a),  # Debezium sends one delete per removed row
    ]
    net = net_rows(spark.createDataFrame(events, "event_json string"))
    rows = sorted(
        (r.purchase_order_id, r.fetched_at, r.export_date) for r in current_rows(net).collect()
    )
    assert rows == [
        ("A", dt.datetime(2026, 1, 2, 3, 4, 5), dt.date(2026, 1, 2)),
        ("B", dt.datetime(2026, 1, 3), dt.date(2026, 1, 2)),
    ], rows
    assert problems(net) == {"negative_rows": 0, "invalid_rows": 0}

    broken = events + [event("d", before=row("C")), event("c", after=row("D", payload_po="X"))]
    assert problems(net_rows(spark.createDataFrame(broken, "event_json string"))) == {
        "negative_rows": 1,  # C was deleted but its insert is missing
        "invalid_rows": 1,  # D's payload names another order
    }
    spark.stop()
    print("check_walmart_changes: OK")


if __name__ == "__main__":
    main()
