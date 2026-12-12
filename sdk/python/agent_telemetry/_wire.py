import json
import re
import sys
import time
from uuid import uuid4

from .registry import EVENTS, SCHEMA_VERSION

_TOKEN = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9._:-]{0,127}")
_EVENT = re.compile(r"[a-z][a-z0-9_]*(?:\.[a-z][a-z0-9_]*)+")
_FIELD = re.compile(r"[a-z][a-z0-9_]{0,62}")
_TRACE = re.compile(r"[0-9a-f]{32}")
_SPAN = re.compile(r"[0-9a-f]{16}")
_MAX_COUNT = 9007199254740991


def _token(value):
    return type(value) is str and _TOKEN.fullmatch(value) is not None


def _attribute(key, value):
    if type(value) is bool:
        encoded = {"boolValue": value}
    elif type(value) is int:
        encoded = {"intValue": str(value)}
    elif type(value) is float:
        encoded = {"doubleValue": value}
    else:
        encoded = {"stringValue": value}
    return {"key": key, "value": encoded}


def resource(component, version, config_hash):
    if not _token(component) or not _token(version):
        return None
    attributes = [
        _attribute("service.name", component),
        _attribute("service.version", version),
        _attribute("service.instance.id", uuid4().hex),
    ]
    if config_hash is not None:
        if not _token(config_hash):
            return None
        attributes.append(_attribute("agent.config.hash", config_hash))
    return {"attributes": attributes}


def _field(kind, value):
    if kind == "token" and _token(value):
        return value
    if kind == "bool" and type(value) is bool:
        return value
    if kind == "count" and type(value) is int and 0 <= value <= _MAX_COUNT:
        return value
    if kind == "number" and type(value) in (int, float) and 0 <= value <= sys.float_info.max:
        return float(value)
    return None


def record(name, data, run_id, session_id, parent_run_id, event_id, trace_id, span_id):
    if type(name) is not str or len(name) > 96 or not _EVENT.fullmatch(name) or type(data) is not dict:
        return None
    spec = EVENTS.get(name)
    if spec is None:
        if not name.startswith("experimental.") or len(data) > 32:
            return None
    elif len(data) > len(spec["required"]) + len(spec["optional"]):
        return None

    # Snapshot before iterating so callers can reuse their dictionaries.
    data = data.copy()
    if spec is not None and not spec["required"].keys() <= data.keys():
        return None
    attributes = []
    for key, value in data.items():
        if type(key) is not str or not _FIELD.fullmatch(key):
            return None
        if spec is None:
            kind = "bool" if type(value) is bool else "number"
        else:
            kind = spec["required"].get(key) or spec["optional"].get(key)
        value = _field(kind, value)
        if value is None:
            return None
        attributes.append(_attribute("agent.data." + key, value))

    for key, value in (("agent.run.id", run_id), ("agent.session.id", session_id),
                       ("agent.parent_run.id", parent_run_id), ("agent.event.id", event_id)):
        if value is not None:
            if not _token(value):
                return None
            attributes.append(_attribute(key, value))
    if event_id is None:
        attributes.append(_attribute("agent.event.id", uuid4().hex))
    attributes.append(_attribute("agent.schema.version", SCHEMA_VERSION))
    result = {"timeUnixNano": str(time.time_ns()), "eventName": name, "attributes": attributes}
    if trace_id is not None:
        if type(trace_id) is not str or not _TRACE.fullmatch(trace_id) or trace_id == "0" * 32:
            return None
        result["traceId"] = trace_id
    if span_id is not None:
        if trace_id is None or type(span_id) is not str or not _SPAN.fullmatch(span_id) or span_id == "0" * 16:
            return None
        result["spanId"] = span_id
    return result


def encode(resource, records):
    scope = {"name": "agent-telemetry.python", "version": "1.1.0"}
    logs = {"resource": resource, "scopeLogs": [{"scope": scope, "logRecords": records}]}
    return json.dumps({"resourceLogs": [logs]}, separators=(",", ":"), allow_nan=False).encode()
