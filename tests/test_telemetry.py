"""What a running depot sends to an OpenTelemetry collector, read from the bytes that leave it."""

import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import pytest
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from depot.repositories.lookups import init_depot

SECRETS = {
    name: f"zq{name}{number}"
    for number, name in enumerate(
        ("content", "title", "author", "notice", "search", "reason", "mailbox", "code", "path", "query", "header", "cookie", "license"),
        start=7310,
    )
}


class Collector:
    """An OTLP/HTTP receiver that keeps every request it gets."""

    def __init__(self):
        received = self.received = defaultdict(list)

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                received[self.path].append(self.rfile.read(int(self.headers["Content-Length"])))
                self.send_response(200)
                self.end_headers()

            def log_message(self, *_args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def spans(self):
        for body in self.received["/v1/traces"]:
            for resource in ExportTraceServiceRequest.FromString(body).resource_spans:
                for scope in resource.scope_spans:
                    yield from scope.spans

    def logs(self):
        for body in self.received["/v1/logs"]:
            for resource in ExportLogsServiceRequest.FromString(body).resource_logs:
                for scope in resource.scope_logs:
                    for record in scope.log_records:
                        yield attributes(resource.resource), record

    def points(self, name):
        """The last point of each series of a metric, by process."""
        last = {}
        for body in self.received["/v1/metrics"]:
            for resource in ExportMetricsServiceRequest.FromString(body).resource_metrics:
                instance = attributes(resource.resource)["service.instance.id"]
                for scope in resource.scope_metrics:
                    for metric in scope.metrics:
                        if metric.name == name:
                            data = getattr(metric, metric.WhichOneof("data"))
                            for point in data.data_points:
                                series = attributes(point)
                                last[instance, json.dumps(series, sort_keys=True)] = (instance, series, point)
        return list(last.values())


def attributes(owner) -> dict:
    return {pair.key: getattr(pair.value, pair.value.WhichOneof("value")) for pair in owner.attributes}


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture()
def running_depot(pg_dsn, pg_pool, tmp_path):
    """Start `depot serve` as a user does; stop() returns what it printed and how long it took to stop."""
    with pg_pool.connection() as conn:
        init_depot(conn, name="traced", maintainer="M", takedown_contact="t@example.test")
    port = _free_port()
    out = open(tmp_path / "out.log", "w+")
    started = []

    def start(endpoint: str):
        env = {name: value for name, value in os.environ.items() if not name.startswith("OTEL_")} | {
            "DEPOT_POSTGRES_DSN": pg_dsn,
            "DEPOT_IDENTITY_SECRET": "telemetry-test-secret",
            "DEPOT_SEGMENTS_DIR": str(tmp_path / "segments"),
            "DEPOT_COOKIE_SECURE": "false",
            "DEPOT_REQUIRE_PG_REPACK": "false",
            "DEPOT_OTP_IN_TERMINAL": "true",
            "DEPOT_EMBEDDED_WORKER": "true",
            "DEPOT_WORKER_MAINTENANCE_SECONDS": "0.5",
            "OTEL_EXPORTER_OTLP_ENDPOINT": endpoint,
            "OTEL_METRIC_EXPORT_INTERVAL": "500",
            "OTEL_BSP_SCHEDULE_DELAY": "200",
            "OTEL_BLRP_SCHEDULE_DELAY": "200",
            "PYTHONUNBUFFERED": "1",
        }
        process = subprocess.Popen(
            [sys.executable, "-c", "import sys; from depot.controllers.cli import entry; sys.exit(entry())"]
            + ["serve", "--host", "127.0.0.1", "--port", str(port), "--workers", "2"],
            env=env,
            stdout=out,
            stderr=subprocess.STDOUT,
        )
        started.append(process)
        url = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 30
        while printed().count("depot started") < 2 or not _healthy(url):
            assert process.poll() is None and time.monotonic() < deadline, printed()
            time.sleep(0.1)
        return url

    def printed() -> str:
        return (tmp_path / "out.log").read_text()

    def stop() -> tuple[str, float]:
        began = time.monotonic()
        started[0].send_signal(signal.SIGTERM)
        started[0].wait(timeout=40)
        return printed(), time.monotonic() - began

    try:
        yield start, printed, stop
    finally:
        for process in started:
            if process.poll() is None:
                process.kill()
                process.wait()
        out.close()


def _healthy(url: str) -> bool:
    try:
        return httpx.get(f"{url}/v1/health").status_code == 204
    except httpx.TransportError:
        return False


def _sign_in(client: httpx.Client, printed, email: str) -> str:
    assert client.post("/api/auth/otp/start", json={"email": email}).status_code == 200
    code = re.findall(rf"{re.escape(email)}: (\d{{8}})", printed())[-1]
    assert client.post("/api/auth/otp/verify", json={"email": email, "code": code}).status_code == 200
    return code


def _wait_for_jobs(printed, count: int) -> None:
    deadline = time.monotonic() + 30
    while printed().count("job ended") < count:
        assert time.monotonic() < deadline, printed()
        time.sleep(0.1)


def test_a_depot_sends_linked_traces_exact_counts_and_logs_without_private_data(running_depot):
    start, printed, stop = running_depot
    collector = Collector()
    try:
        url = start(collector.url)
        email = f"{SECRETS['mailbox']}@example.test"
        headers = {"X-Forwarded-For": SECRETS["header"], "User-Agent": SECRETS["header"]}
        caller_trace, caller_span = "a" * 32, "b" * 16
        asks_not_to_record = {"traceparent": f"00-{caller_trace}-{caller_span}-00"}
        with httpx.Client(base_url=url, headers=headers) as client:
            otp = _sign_in(client, printed, email)
            session = client.cookies["depot_session"] if "depot_session" in client.cookies else next(iter(client.cookies.values()))
            client.cookies.set("other", SECRETS["cookie"])
            assert client.post("/api/auth/otp/verify", json={"email": email, "code": SECRETS["code"]}).status_code == 401
            body = {"code": "CC0-1.0", "name": SECRETS["license"], "text": SECRETS["license"]}
            assert client.post("/api/licenses", json=body).status_code == 200
            added = client.post(
                "/api/texts",
                json={
                    "text": f"A river, {SECRETS['content']}.",
                    "licenses": ["CC0-1.0"],
                    "title": SECRETS["title"],
                    "authors": [SECRETS["author"]],
                    "notice": SECRETS["notice"],
                },
            )
            assert added.status_code == 201
            text_id = added.json()["id"]
            assert client.post("/api/search", json={"search": SECRETS["search"]}, headers=asks_not_to_record).status_code == 200
            client.get(f"/{SECRETS['path']}?q={SECRETS['query']}")
            client.get(f"/api/texts/{SECRETS['path']}", headers={"traceparent": SECRETS["header"]})
            client.get(f"/api/auth/oidc/callback?code={SECRETS['code']}&state={SECRETS['query']}")
            # PostgreSQL cannot store this name: an exception nothing handles, with the value in reach.
            unstorable = {"code": "BAD", "name": f"{SECRETS['license']}\x00", "text": "t"}
            assert client.post("/api/licenses", json=unstorable).status_code == 500
            admission = {
                "action": "decide",
                "params": {"status": "admitted", "reason": SECRETS["reason"]},
                "text_ids": [text_id],
            }
            admitted = client.post("/api/jobs/mass-update", json=admission)
            assert admitted.status_code == 202, admitted.text
            _wait_for_jobs(printed, 1)
            # The reason this job fails names the unknown license.
            relicense = {"action": "relicense", "params": {"licenses": [SECRETS["license"]]}, "text_ids": [text_id]}
            refused = client.post("/api/jobs/mass-update", json=relicense)
            assert refused.status_code == 202, refused.text
            _wait_for_jobs(printed, 2)
            assert SECRETS["license"] in client.get(f"/api/jobs/{refused.json()['id']}").json()["error"]
            snapshot = client.post("/api/snapshots", json={"note": SECRETS["reason"]}).json()["id"]
            frozen = client.post(f"/api/snapshots/{snapshot}/freeze")
            assert frozen.status_code == 202
            _wait_for_jobs(printed, 3)
            needles = {"needles": [{"text": text_id}], "reason": SECRETS["reason"]}
            erasure = client.post("/api/erasures", json=needles)
            assert erasure.status_code == 201, erasure.text
            decision = {"status": "admitted", "reason": SECRETS["reason"]}
            decided = client.post(f"/api/erasures/{erasure.json()['id']}/decide", json=decision)
            assert decided.status_code == 200, decided.text
            _wait_for_jobs(printed, 4)
        for _ in range(40):  # one connection each, so that both processes serve some
            assert httpx.get(f"{url}/v1/about").status_code == 200
        time.sleep(1.2)
        stop()
    finally:
        collector.close()

    sent = b"\n".join(body for bodies in collector.received.values() for body in bodies)
    private = {**SECRETS, "one-time code": otp, "session": session, "address": "127.0.0.1", "account": "account_id"}
    assert [name for name, value in private.items() if value.encode() in sent] == []

    spans = list(collector.spans())
    by_name = {span.name: span for span in spans}
    for request, job in (
        ("POST /api/snapshots/{snapshot_id}/freeze", "job snapshot_freeze"),
        ("POST /api/erasures/{erasure_id}/decide", "job erasure"),
    ):
        assert by_name[request].trace_id == by_name[job].trace_id, sorted(by_name)
        calls = {span.name.split()[0] for span in spans if span.parent_span_id == by_name[job].span_id}
        assert {"postgresql", "storage"} <= calls
    failed = [span for span in spans if attributes(span).get("http.response.status_code") == 500 or span.status.code == 2]
    assert any(span.name == "POST /api/licenses" for span in failed)
    assert not any("/v1/health" in span.name for span in spans)
    searched = by_name["POST /api/search"]
    assert (searched.trace_id.hex(), searched.parent_span_id.hex()) == (caller_trace, caller_span)

    about = [
        (instance, point.count)
        for instance, series, point in collector.points("http.server.request.duration")
        if series.get("http.route") == "/v1/about"
    ]
    assert sum(count for _, count in about) == 40
    assert len({instance for instance, _ in about}) == 2
    jobs = {
        (series["depot.job.kind"], series["depot.job.outcome"]): point.count
        for _, series, point in collector.points("depot.job.duration")
    }
    assert jobs == {("mass_update", "done"): 1, ("mass_update", "failed"): 1, ("snapshot_freeze", "done"): 1, ("erasure", "done"): 1}
    sign_ins = defaultdict(int)
    for _, series, point in collector.points("depot.sign_ins"):
        sign_ins[series["depot.sign_in.outcome"]] += point.as_int
    assert sign_ins == {"done": 1, "failed": 1}
    for name in (
        "depot.call.duration",
        "depot.maintenance.duration",
        "depot.maintenance.last_success",
        "depot.jobs.queued",
        "depot.jobs.queued.oldest_age",
        "depot.erasures.unfinished",
        "depot.erasures.unfinished.oldest_age",
        "depot.changes.unnumbered.oldest_age",
        "db.client.connection.count",
        "db.client.connection.pending_requests",
        "process.memory.usage",
        "process.cpu.time",
        "http.server.active_requests",
    ):
        assert collector.points(name), name

    events = defaultdict(list)
    for resource, record in collector.logs():
        assert resource["service.name"] == "wic-depot"
        events[record.body.string_value].append(record)
    assert len(events["depot started"]) == len(events["depot stopped"]) == 2
    assert len(events["job started"]) == len(events["job ended"]) == 4
    assert by_name["job erasure"].trace_id in {record.trace_id for record in events["job ended"]}
    (failure,) = events["request failed"]
    assert attributes(failure)["http.route"] == "/api/licenses"
    assert "repositories/lookups.py" in attributes(failure)["depot.error.place"]


def test_an_absent_collector_changes_no_answer_and_does_not_block_the_stop(running_depot):
    start, printed, stop = running_depot
    url = start(f"http://127.0.0.1:{_free_port()}")
    slowest = 0.0
    for _ in range(60):
        began = time.monotonic()
        assert httpx.get(f"{url}/v1/about").status_code == 200
        slowest = max(slowest, time.monotonic() - began)
    time.sleep(1.0)
    assert httpx.get(f"{url}/v1/about").status_code == 200
    _output, seconds = stop()
    assert slowest < 1.0
    assert seconds < 15.0
