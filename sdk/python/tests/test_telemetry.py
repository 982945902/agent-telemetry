import json
import os
import socket
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import patch

from agent_telemetry import Telemetry
from agent_telemetry.registry import SCHEMA_VERSION


def attributes(item):
    return {entry["key"]: entry["value"] for entry in item["attributes"]}


class Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        server = self.server
        body = self.rfile.read(int(self.headers["Content-Length"]))
        server.received.append((self.path, self.headers.get("Content-Type"), body))
        server.started.set()
        server.release.wait(2)
        status = server.responses.pop(0) if server.responses else 200
        if status is None:
            return  # Lost response after receiving the request.
        self.send_response(status)
        if status == 307:
            self.send_header("Location", server.endpoint + "/redirected")
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, *args):
        pass


class TelemetryTests(unittest.TestCase):
    def collector(self, *responses):
        server = HTTPServer(("127.0.0.1", 0), Receiver)
        server.endpoint = f"http://127.0.0.1:{server.server_port}/v1/logs"
        server.received = []
        server.responses = list(responses)
        server.started = threading.Event()
        server.release = threading.Event()
        server.release.set()
        thread = threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        self.addCleanup(server.release.set)
        return server

    def client(self, **options):
        client = Telemetry("runner", **options)
        self.addCleanup(client.close)
        return client

    def test_flush_and_close_preserve_wire_context(self):
        server = self.collector()
        with patch.dict(os.environ, {"AGENT_TELEMETRY_ENDPOINT": server.endpoint}):
            client = self.client(config_hash="sha256:abc")
        data = {"tool": "read", "duration_ms": 12, "ok": False}
        self.assertTrue(client.event("tool.executed", data, run_id="cross-lang", session_id="fixture",
                                     parent_run_id="outer", event_id="execution-1", trace_id="a" * 32,
                                     span_id="b" * 16))
        data["tool"] = "unrelated"
        self.assertTrue(client.flush())
        self.assertEqual(client.sent, 1)
        self.assertTrue(client.event("experimental.metrics", {"ratio": 0.75, "ready": True}))
        self.assertTrue(client.close())
        self.assertTrue(client.close())
        self.assertFalse(client.event("run.started", {}))
        self.assertEqual((client.sent, client.dropped), (2, 1))
        path, content_type, body = server.received[0]
        self.assertEqual((path, content_type), ("/v1/logs", "application/json"))
        logs, = json.loads(body)["resourceLogs"]
        resource = attributes(logs["resource"])
        self.assertEqual(resource["service.name"], {"stringValue": "runner"})
        self.assertEqual(resource["service.version"], {"stringValue": "unknown"})
        self.assertEqual(resource["agent.config.hash"], {"stringValue": "sha256:abc"})
        self.assertRegex(resource["service.instance.id"]["stringValue"], r"^[0-9a-f]{32}$")
        scope, = logs["scopeLogs"]
        self.assertEqual(scope["scope"], {"name": "agent-telemetry.python", "version": "1.1.0"})
        record, = scope["logRecords"]
        self.assertEqual(record["eventName"], "tool.executed")
        self.assertRegex(record["timeUnixNano"], r"^[0-9]+$")
        self.assertEqual((record["traceId"], record["spanId"]), ("a" * 32, "b" * 16))
        self.assertNotIn("body", record)
        self.assertEqual(attributes(record), {
            "agent.schema.version": {"stringValue": SCHEMA_VERSION},
            "agent.event.id": {"stringValue": "execution-1"},
            "agent.run.id": {"stringValue": "cross-lang"},
            "agent.session.id": {"stringValue": "fixture"},
            "agent.parent_run.id": {"stringValue": "outer"},
            "agent.data.tool": {"stringValue": "read"},
            "agent.data.duration_ms": {"intValue": "12"},
            "agent.data.ok": {"boolValue": False},
        })
        second, = json.loads(server.received[1][2])["resourceLogs"]
        self.assertEqual(second["resource"], logs["resource"])
        metric, = second["scopeLogs"][0]["logRecords"]
        self.assertEqual(attributes(metric)["agent.data.ratio"], {"doubleValue": 0.75})

    def test_invalid_data_and_context_never_reach_collector(self):
        server = self.collector()
        client = self.client(endpoint=server.endpoint)
        tool = {"tool": "read", "duration_ms": 12, "ok": True}
        bad = [
            ("unknown.event", {}), ("run.started", {"prompt": "text"}), ("tool.executed", {}),
            ("tool.executed", tool | {"ok": 1}), ("tool.executed", tool | {"tool": "/home"}),
            ("experimental.a", {"value": "secret"}), ("experimental.X", {}),
            ("experimental.a", {"a.b": 1}), ("experimental.a", {"x" * 64: True}),
            ("experimental.a", {"0": 1}),
            ("experimental.a", {"x" + str(i): 1 for i in range(33)}),
            ("experimental.a", {"value": float("nan")}), ("experimental.a", {"value": float("inf")}),
            ("experimental.a", {"value": -0.1}), ("experimental.a", {"value": 10**500}),
            ("run.started", []), ([], {}), ("experimental.a", {1: True}),
        ]
        bad.extend(("tool.executed", tool | {"duration_ms": n}) for n in (False, -1, 1.5, 2**53))
        for name, data in bad:
            with self.subTest(name=name, data=data):
                self.assertFalse(client.event(name, data))
        contexts = [
            {"body": "text"},
            {"session_id": ""}, {"run_id": "two words"}, {"parent_run_id": 1}, {"event_id": "x" * 129},
            {"trace_id": "0" * 32}, {"trace_id": "A" * 32}, {"trace_id": "a" * 31},
            {"span_id": "b" * 16}, {"trace_id": "a" * 32, "span_id": "0" * 16},
            {"trace_id": "a" * 32, "span_id": "g" * 16},
        ]
        for context in contexts:
            with self.subTest(context=context):
                self.assertFalse(client.event("run.started", {}, **context))
        self.assertTrue(client.close())
        self.assertEqual(client.dropped, len(bad) + len(contexts))
        self.assertEqual(server.received, [])

    def test_flush_tracks_in_flight_and_close_stops_admission(self):
        server = self.collector()
        server.release.clear()
        client = self.client(endpoint=server.endpoint, queue_size=2)
        try:
            self.assertTrue(client.event("run.started", {}))
            self.assertTrue(server.started.wait(1))
            self.assertFalse(client.flush(timeout=0))
            self.assertTrue(client.event("run.started", {}))
            self.assertFalse(client.event("run.started", {}))
            self.assertFalse(client.close(timeout=0))
            self.assertFalse(client.event("run.started", {}))
        finally:
            server.release.set()
        self.assertTrue(client.close())
        self.assertEqual((client.sent, client.dropped), (2, 2))

    def test_endpoint_and_resource_validation(self):
        for endpoint in ("", "http://localhost/v1/logs", "https://127.0.0.1/v1/logs",
                         "http://127.0.0.1@other/v1/logs", "http://127.0.0.1:65536/v1/logs",
                         "http://[::2]/v1/logs", "http://127.0.0.1/v1/logs?key=secret"):
            with self.subTest(endpoint=endpoint):
                client = self.client(endpoint=endpoint)
                self.assertFalse(client.event("run.started", {}))
                self.assertEqual(client.dropped, 1)
        for options in ({"version": "a b"}, {"config_hash": "/bad"}, {"queue_size": 0}):
            self.assertFalse(self.client(**options).event("run.started", {}))

    def test_unreachable_collector_drops_after_flush(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            client = self.client(endpoint=f"http://127.0.0.1:{sock.getsockname()[1]}/v1/logs")
            self.assertTrue(client.event("run.started", {}))
            self.assertTrue(client.flush())
            self.assertEqual((client.sent, client.dropped), (0, 1))

    def test_retry_preserves_bytes_and_id_after_transient_or_lost_response(self):
        for status in (503, None):
            with self.subTest(status=status):
                server = self.collector(status, 200)
                with patch.dict(os.environ, {"AGENT_TELEMETRY_ENDPOINT": "invalid"}):
                    client = self.client(endpoint=server.endpoint)
                self.assertTrue(client.event("run.started", {}))
                self.assertTrue(client.close())
                self.assertEqual((client.sent, client.dropped), (1, 0))
                first, second = server.received
                self.assertEqual(first, second)
                log = json.loads(first[2])["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]
                self.assertRegex(attributes(log)["agent.event.id"]["stringValue"], r"^[0-9a-f]{32}$")

    def test_retry_budget_permanent_errors_and_redirects(self):
        for statuses in ((429, 503), (400,), (307,)):
            with self.subTest(statuses=statuses):
                server = self.collector(*statuses)
                client = self.client(endpoint=server.endpoint)
                self.assertTrue(client.event("run.started", {}))
                self.assertTrue(client.close())
                self.assertEqual((client.sent, client.dropped), (0, 1))
                self.assertEqual(len(server.received), len(statuses))
