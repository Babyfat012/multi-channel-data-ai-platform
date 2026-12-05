"""P3-06: a redeploy stops the running Flink job with a savepoint and resumes from it; no running job = fresh start."""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from scripts.ml import run_stream_feature_jobs as jobs


def flink(overview, savepoint):
    """Fake Flink REST: /jobs/overview, POST /jobs/<id>/stop, GET /jobs/<id>/savepoints/<trigger>."""
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def reply(self, body):
            data = json.dumps(body).encode()
            self.send_response(200)
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            calls.append(("GET", self.path))
            self.reply({"jobs": overview} if self.path == "/jobs/overview" else savepoint)

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            calls.append(("POST", self.path, body))
            self.reply({"request-id": "t1"})

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_port}", calls, server


def test_stops_with_savepoint_and_returns_its_path():
    done = {"status": {"id": "COMPLETED"}, "operation": {"location": "file:/sp/abc"}}
    overview = [
        {"name": "j", "state": "RUNNING", "jid": "a"},
        {"name": "j", "state": "FINISHED", "jid": "b"},
    ]
    url, calls, server = flink(overview, done)
    try:
        assert jobs.stop_with_savepoint(url, "j") == "file:/sp/abc"
    finally:
        server.shutdown()
    assert ("POST", "/jobs/a/stop", {"targetDirectory": jobs.SAVEPOINTS, "drain": False}) in calls
    assert ("GET", "/jobs/a/savepoints/t1") in calls


def test_no_running_job_means_fresh_start():
    url, calls, server = flink([{"name": "j", "state": "CANCELED", "jid": "a"}], {})
    try:
        assert jobs.stop_with_savepoint(url, "j") is None
    finally:
        server.shutdown()
    assert not [c for c in calls if c[0] == "POST"]


def test_failed_savepoint_stops_the_deploy():
    failed = {"status": {"id": "COMPLETED"}, "operation": {"failure-cause": {"class": "x"}}}
    url, _, server = flink([{"name": "j", "state": "RUNNING", "jid": "a"}], failed)
    try:
        with pytest.raises(SystemExit, match="savepoint of j failed"):
            jobs.stop_with_savepoint(url, "j")
    finally:
        server.shutdown()
