"""Submit the TWO PyFlink stream feature jobs to the Flink ML cluster (2.2): ml-sku-return-24h-online and -offline.

Same file flink_jobs/ml/sku_return_feature.py with a different --sink. A RUNNING job with the same name is stopped
with a savepoint first and the new one starts from it (P3-06): Kafka offsets and the 24h window/dedup state carry over,
so a redeploy neither duplicates jobs nor re-reads the topic from the start (which would rewrite the offline Parquet).
Only a first deploy (no running job) reads the topic from `earliest`. COMPOSE overrides the compose command (EC2 presets the AWS overlay);
locally the Flink ML cluster gets MinIO keys and kind Redis from docker-compose.yml.

    python3 -m scripts.ml.run_stream_feature_jobs
"""

import json
import os
import shlex
import sys
import time
import urllib.request

from scripts.common import ROOT, run

TOPIC = "order_snapshots.return_events"
SAVEPOINTS = (
    "file:///opt/flink/output/savepoints"  # same shared volume as execution.checkpointing.dir
)


def rest_json(url: str, body: dict | None = None) -> dict:
    """GET (or POST a JSON body) on the Flink REST API."""
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)


def stop_with_savepoint(rest: str, name: str) -> str | None:
    """Stop the RUNNING job with this name, keeping a savepoint; its path, or None when no such job runs.

    A failed savepoint stops the deploy: cancelling instead would lose the state and re-read the topic.
    """
    jobs = [j for j in rest_json(f"{rest}/jobs/overview")["jobs"] if j["name"] == name]
    running = [j["jid"] for j in jobs if j["state"] == "RUNNING"]
    if not running:
        return None
    if len(running) > 1:
        sys.exit(f"{len(running)} RUNNING jobs named {name}: stop the extras by hand first")
    jid = running[0]
    trigger = rest_json(f"{rest}/jobs/{jid}/stop", {"targetDirectory": SAVEPOINTS, "drain": False})
    for _ in range(60):
        result = rest_json(f"{rest}/jobs/{jid}/savepoints/{trigger['request-id']}")
        if result["status"]["id"] == "COMPLETED":
            operation = result["operation"]
            if "location" not in operation:
                sys.exit(f"savepoint of {name} failed: {operation.get('failure-cause')}")
            print(f"stopped {name} {jid} with savepoint {operation['location']}")
            return operation["location"]
        time.sleep(5)
    sys.exit(f"savepoint of {name} not done after 5 minutes; the job keeps running")


def main() -> None:
    """Create the topic with infinite retention, then (re)submit both sinks."""
    os.chdir(ROOT)
    compose = shlex.split(
        os.environ.get("COMPOSE") or "docker compose --profile stream --profile flink-ml"
    )
    kafka = [*compose, "exec", "-T", "kafka"]
    bootstrap = ["--bootstrap-server", "localhost:9092"]
    # Records carry (past) event time: without retention.ms=-1 Kafka deletes them immediately by timestamp.
    run(
        [
            *kafka,
            "/opt/kafka/bin/kafka-topics.sh",
            *bootstrap,
            "--create",
            "--if-not-exists",
            "--topic",
            TOPIC,
            "--partitions",
            "3",
            "--replication-factor",
            "1",
            "--config",
            "retention.ms=-1",
        ]
    )
    run(
        [
            *kafka,
            "/opt/kafka/bin/kafka-configs.sh",
            *bootstrap,
            "--alter",
            "--entity-type",
            "topics",
            "--entity-name",
            TOPIC,
            "--add-config",
            "retention.ms=-1",
        ]
    )
    rest = f"http://localhost:{os.environ.get('FLINK_ML_UI_PORT', '8086')}"
    for sink in ("online", "offline"):
        savepoint = stop_with_savepoint(rest, f"ml-sku-return-24h-{sink}")
        # ponytail: operators have auto-generated uids; a topology change makes the restore fail (loudly), set .uid() if that bites.
        resume = ["-s", savepoint] if savepoint else []
        run(
            [
                *compose,
                "exec",
                "-T",
                "flink-ml-jobmanager",
                "./bin/flink",
                "run",
                "-d",
                *resume,
                "-py",
                "/opt/flink/jobs/ml/sku_return_feature.py",
                "--sink",
                sink,
            ]
        )


if __name__ == "__main__":
    main()
