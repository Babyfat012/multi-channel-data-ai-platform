"""Configure logical CDC for the simulated Walmart source and register Debezium.

CDC is the only path from ``walmart.orders`` into the lakehouse, so the connector uses
``snapshot.mode=initial``: it first emits every existing row (op ``r``), then streams each
commit, with no gap and no overlap between the two. Kafka keeps events for 7 days (broker
default); Bronze keeps them for good, and a new snapshot is the way to rebuild from scratch.

Start, or rebuild from scratch (``--reset`` deletes the connector, its replication slot and
the topic, so the next registration starts a new topic incarnation with a full snapshot):

    python -m data_generator load-postgres --source <root> --dsn <dsn> --sample-days 2
    python scripts/data/setup_order_snapshots_debezium.py --env-file .env [--reset]
    FRESH=1 python3 -m scripts.data.run_bronze_stream_jobs

The Flink deploy comes last and with FRESH=1, so it reads the new topic from offset 0. After
this, add data only with ``load-postgres --append-day``: a full reload TRUNCATEs the table.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import psycopg
from confluent_kafka.admin import AdminClient, NewTopic

CONNECTOR_NAME = "platform-walmart-orders"
TOPIC = "platform_cdc.walmart.orders"
SLOT = "platform_walmart_orders"


def load_settings(path: Path) -> dict[str, str]:
    """Read the project's simple KEY=VALUE env file, with file values preferred."""
    values = dict(os.environ)
    if not path.is_file():
        raise FileNotFoundError(f"Config file not found: {path}")
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.partition("=")
        if not sep:
            raise ValueError(f"Invalid line in {path}: {key!r}")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        values[key.strip()] = value
    return values


def connect_postgres(settings: dict[str, str]) -> psycopg.Connection:
    """Autocommit connection to the source database from the host."""
    return psycopg.connect(
        host="127.0.0.1",
        port=int(settings.get("POSTGRES_PORT", "5432")),
        dbname=settings["POSTGRES_DB"],
        user=settings["POSTGRES_USER"],
        password=settings["POSTGRES_PASSWORD"],
        autocommit=True,
    )


def connect_url(settings: dict[str, str]) -> str:
    """Kafka Connect REST URL of the connector."""
    return f"http://127.0.0.1:{settings.get('DEBEZIUM_PORT', '8084')}/connectors/{CONNECTOR_NAME}"


def reset(settings: dict[str, str]) -> None:
    """Delete connector, replication slot and topic; each step is skipped if already gone."""
    try:
        urllib.request.urlopen(
            urllib.request.Request(connect_url(settings), method="DELETE"), timeout=30
        )
        print(f"Debezium: deleted connector {CONNECTOR_NAME}")
    except urllib.error.HTTPError as exc:
        if exc.code != 404:
            raise
    with connect_postgres(settings) as conn, conn.cursor() as cur:
        for _ in range(30):  # the slot stays active for a moment after the connector stops
            cur.execute("SELECT active FROM pg_replication_slots WHERE slot_name = %s", (SLOT,))
            row = cur.fetchone()
            if row is None:
                break
            if not row[0]:
                cur.execute("SELECT pg_drop_replication_slot(%s)", (SLOT,))
                print(f"PostgreSQL: dropped replication slot {SLOT}")
                break
            time.sleep(2)
        else:
            raise RuntimeError(f"Replication slot {SLOT} is still in use after 60 s")
    admin = AdminClient({"bootstrap.servers": f"127.0.0.1:{settings.get('KAFKA_PORT', '9094')}"})
    try:
        admin.delete_topics([TOPIC])[TOPIC].result(timeout=30)
        print(f"Kafka: deleted topic {TOPIC}")
    except Exception as exc:
        if "UNKNOWN_TOPIC_OR_PART" not in str(exc):
            raise
    for _ in range(30):  # deletion is asynchronous; creating too early fails
        if TOPIC not in admin.list_topics(timeout=10).topics:
            return
        time.sleep(1)
    raise RuntimeError(f"Kafka topic {TOPIC} still exists after 30 s")


def configure_postgres(settings: dict[str, str]) -> None:
    """Enable logical replication and prepare the publication source table."""
    with connect_postgres(settings) as conn, conn.cursor() as cur:
        cur.execute("SHOW wal_level")
        wal_level = cur.fetchone()[0]
        if wal_level != "logical":
            raise RuntimeError(f"PostgreSQL wal_level={wal_level}; logical is required")

        # The source has no primary key. FULL supplies before-values for
        # UPDATE/DELETE; it is required for a usable CDC change log.
        cur.execute("ALTER TABLE walmart.orders REPLICA IDENTITY FULL")
        cur.execute(
            "SELECT 1 FROM pg_publication WHERE pubname = %s",
            ("platform_walmart_orders",),
        )
        if cur.fetchone() is None:
            cur.execute("CREATE PUBLICATION platform_walmart_orders FOR TABLE walmart.orders")
        else:
            cur.execute(
                "SELECT 1 FROM pg_publication_tables "
                "WHERE pubname = %s AND schemaname = %s AND tablename = %s",
                ("platform_walmart_orders", "walmart", "orders"),
            )
            if cur.fetchone() is None:
                cur.execute("ALTER PUBLICATION platform_walmart_orders ADD TABLE walmart.orders")
    print("PostgreSQL: WAL logical, replica identity FULL, publication ready")


def configure_topic(settings: dict[str, str]) -> None:
    """Ensure the configured CDC topic exists with the expected partitioning."""
    admin = AdminClient({"bootstrap.servers": f"127.0.0.1:{settings.get('KAFKA_PORT', '9094')}"})
    future = admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1)])[TOPIC]
    try:
        future.result(timeout=30)
        print(f"Kafka: created topic {TOPIC} with one partition")
    except Exception as exc:
        if "TOPIC_ALREADY_EXISTS" not in str(exc):
            raise
        print(f"Kafka: topic {TOPIC} already exists")


def register_connector(settings: dict[str, str]) -> None:
    """Register or update the Debezium PostgreSQL connector through REST."""
    config = {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "tasks.max": "1",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": settings["POSTGRES_USER"],
        "database.password": settings["POSTGRES_PASSWORD"],
        "database.dbname": settings["POSTGRES_DB"],
        "topic.prefix": "platform_cdc",
        "table.include.list": "walmart.orders",
        "plugin.name": "pgoutput",
        "slot.name": SLOT,
        "publication.name": "platform_walmart_orders",
        "publication.autocreate.mode": "disabled",
        "snapshot.mode": "initial",
        "tombstones.on.delete": "false",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
    }
    url = f"{connect_url(settings)}/config"
    request = urllib.request.Request(
        url,
        data=json.dumps(config).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            if response.status not in (200, 201):
                raise RuntimeError(f"Kafka Connect returned HTTP {response.status}")
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        detail = detail.replace(settings["POSTGRES_PASSWORD"], "<password hidden>")
        raise RuntimeError(f"Kafka Connect HTTP {exc.code}: {detail}") from exc
    print(f"Debezium: registered connector {CONNECTOR_NAME}; topic {TOPIC}")


def main() -> int:
    """Configure PostgreSQL, Kafka topic, and the Debezium connector."""
    parser = argparse.ArgumentParser(description="Set up CDC for walmart.orders")
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Delete connector, slot and topic first, so the registration takes a new full snapshot",
    )
    args = parser.parse_args()
    settings = load_settings(args.env_file)
    if args.reset:
        reset(settings)
    configure_postgres(settings)
    configure_topic(settings)
    register_connector(settings)
    return 0


if __name__ == "__main__":
    sys.exit(main())
