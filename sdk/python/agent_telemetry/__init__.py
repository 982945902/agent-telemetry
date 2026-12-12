"""Dependency-free OTLP/HTTP logs for a local Agent Telemetry collector."""

import http.client
import os
import re
import threading
import time
from collections import deque

from . import _wire
from .traceparent import parse_traceparent

__all__ = ["Telemetry", "parse_traceparent"]

_DEFAULT = "http://127.0.0.1:17321/v1/logs"
_ENDPOINT = re.compile(r"http://(127\.0\.0\.1|\[::1\])(?::([0-9]{1,5}))?(/[a-zA-Z0-9._~%/-]*)")
_TRANSIENT = {429, 502, 503, 504}


def _destination(endpoint):
    if endpoint is None:
        endpoint = os.environ.get("AGENT_TELEMETRY_ENDPOINT", _DEFAULT)
    match = _ENDPOINT.fullmatch(endpoint) if type(endpoint) is str else None
    if not match:
        return None
    host, port, path = match.groups()
    port = int(port or 80)
    if 1 <= port <= 65535:
        return host.strip("[]"), port, path
    return None


def _deliver(destination, body):
    host, port, path = destination
    for attempt in range(2):
        if attempt:
            time.sleep(0.05)
        connection = http.client.HTTPConnection(host, port, timeout=0.25)
        try:
            connection.request("POST", path, body, {"Content-Type": "application/json"})
            with connection.getresponse() as response:
                if response.status == 200:
                    return True
                if response.status not in _TRANSIENT:
                    return False
                # A longer or unknown delay exceeds this client's retry budget.
                if response.getheader("Retry-After", "0") != "0":
                    return False
        except OSError:
            # Transport failures may occur after acceptance. Reuse the exact bytes.
            continue
        except http.client.HTTPException:
            return False
        finally:
            connection.close()
    return False


class Telemetry:
    """One bounded FIFO and one daemon sender per client. Invalid settings disable sending."""

    def __init__(self, component: str, *, endpoint: str | None = None, version: str = "unknown",
                 config_hash: str | None = None, queue_size: int = 256):
        self._condition = threading.Condition()
        self._pending = deque()
        self._capacity = queue_size
        self._accepted = self._finished = 0
        self.sent = self.dropped = 0
        self._closed = False
        self._worker = None
        self._destination = _destination(endpoint)
        self._resource = _wire.resource(component, version, config_hash)
        if self._destination and self._resource and type(queue_size) is int and queue_size > 0:
            self._worker = threading.Thread(target=self._send, name="agent-telemetry", daemon=True)
            try:
                self._worker.start()
            except RuntimeError:
                # Hosts may disallow new threads, including during interpreter shutdown.
                self._worker = None

    def event(self, name: str, data: dict, *, run_id: str | None = None,
              session_id: str | None = None, parent_run_id: str | None = None,
              event_id: str | None = None, trace_id: str | None = None,
              span_id: str | None = None, **unknown) -> bool:
        """Return whether the record was queued. Never wait for network I/O or queue space."""
        with self._condition:
            if (unknown or self._closed or self._worker is None
                    or self._accepted - self._finished >= self._capacity):
                self.dropped += 1
                return False
            item = _wire.record(name, data, run_id, session_id, parent_run_id, event_id, trace_id, span_id)
            if item is None:
                self.dropped += 1
                return False
            self._pending.append(item)
            self._accepted += 1
            self._condition.notify_all()
            return True

    def _send(self):
        while True:
            with self._condition:
                self._condition.wait_for(lambda: self._pending or self._closed)
                if not self._pending:
                    return
                batch = [self._pending.popleft() for _ in range(min(64, len(self._pending)))]
            delivered = _deliver(self._destination, _wire.encode(self._resource, batch))
            with self._condition:
                self._finished += len(batch)
                if delivered:
                    self.sent += len(batch)
                else:
                    self.dropped += len(batch)
                self._condition.notify_all()

    def flush(self, timeout: float = 3.0) -> bool:
        """Wait for previously queued records to finish, including drops. False on timeout."""
        with self._condition:
            target = self._accepted
            return self._condition.wait_for(lambda: self._finished >= target, timeout)

    def close(self, timeout: float = 3.0) -> bool:
        """Stop accepting events and drain. Call again after a timeout to resume waiting."""
        with self._condition:
            self._closed = True
            self._condition.notify_all()
        if self._worker is None:
            return True
        self._worker.join(timeout)
        return not self._worker.is_alive()
