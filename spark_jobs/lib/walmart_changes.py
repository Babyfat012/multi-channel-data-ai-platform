"""Debezium change events of `walmart.orders` -> the rows the source table holds now.

The source has no primary key and may hold identical rows, so a row is identified by all of its columns and
counted: c/r (insert, snapshot read) add the `after` row, d removes the `before` row, u does both.
Rows with a positive net count are the table; a negative one means an event is missing.
A sum does not depend on order, so no sorting by LSN is needed.

Debezium encodings (JsonConverter, schemas off): TIMESTAMPTZ -> ISO string, DATE -> days since 1970-01-01,
JSONB -> the JSON text PostgreSQL prints (the same text JDBC reads with `raw_payload::text`).
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

KEY = ["purchase_order_id", "fetched_at", "export_date", "raw_payload"]
_ROW = StructType(
    [
        StructField("purchase_order_id", StringType()),
        StructField("fetched_at", StringType()),
        StructField("export_date", IntegerType()),
        StructField("raw_payload", StringType()),
    ]
)
_EVENT = StructType(
    [
        StructField("op", StringType()),
        StructField("before", _ROW),
        StructField("after", _ROW),
    ]
)


def net_rows(changes: DataFrame) -> DataFrame:
    """One line per distinct source row with `net` = times added - times removed (column `event_json`)."""
    events = changes.select(F.from_json("event_json", _EVENT).alias("e"))
    added = events.filter(F.col("e.op").isin("c", "r", "u")).select(
        "e.after.*", F.lit(1).alias("n")
    )
    removed = events.filter(F.col("e.op").isin("d", "u")).select("e.before.*", F.lit(-1).alias("n"))
    return added.unionByName(removed).groupBy(*KEY).agg(F.sum("n").alias("net"))


def current_rows(net: DataFrame) -> DataFrame:
    """Each row repeated `net` times, typed like the source table (what JDBC read)."""
    return (
        net.filter(F.col("net") > 0)
        .withColumn("_copy", F.explode(F.sequence(F.lit(1), F.col("net"))))
        .select(
            "purchase_order_id",
            "raw_payload",
            F.to_timestamp("fetched_at").alias("fetched_at"),
            F.expr("date_from_unix_date(export_date)").alias("export_date"),
        )
    )


def problems(net: DataFrame) -> dict[str, int]:
    """Counts that must be 0 before the table is replaced."""
    row = net.agg(
        F.sum(F.when(F.col("net") < 0, 1).otherwise(0)).alias("negative"),
        F.sum(
            F.when(
                (F.col("net") > 0)
                & (
                    F.col("purchase_order_id").isNull()
                    | F.col("fetched_at").isNull()
                    | F.col("export_date").isNull()
                    | F.col("raw_payload").isNull()
                    | ~F.get_json_object("raw_payload", "$.purchaseOrderId").eqNullSafe(
                        F.col("purchase_order_id")
                    )
                ),
                1,
            ).otherwise(0)
        ).alias("invalid"),
    ).first()
    return {"negative_rows": int(row["negative"] or 0), "invalid_rows": int(row["invalid"] or 0)}
