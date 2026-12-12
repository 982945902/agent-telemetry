"""W3C correlation for logs only. Do not copy arbitrary incoming headers."""
import re

_HEADER = re.compile(r"(?!ff)([0-9a-f]{2})-((?!0{32})[0-9a-f]{32})-((?!0{16})[0-9a-f]{16})-[0-9a-f]{2}(-[!-+\--~]+)?")


def parse_traceparent(value: str) -> dict[str, str] | None:
    match = _HEADER.fullmatch(value) if type(value) is str else None
    if not match or (match[1] == "00" and match[4]):
        return None
    return {"trace_id": match[2], "span_id": match[3]}
