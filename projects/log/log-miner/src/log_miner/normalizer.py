"""Tolerant input normalization and stack-trace extraction."""

import json
import re
from datetime import UTC, datetime
from typing import Any

from .models import LogRecord

_EXCEPTION = re.compile(r"\b([\w.]+(?:Exception|Error|Throwable))\b")


def normalize(data: bytes | str | dict[str, Any]) -> tuple[LogRecord | None, str | None]:
    """Return a valid record or a stable drop reason."""
    try:
        obj = json.loads(data) if isinstance(data, (str, bytes)) else data
        if not isinstance(obj, dict):
            return None, "invalid_json"
        service = obj.get("service") or obj.get("app") or obj.get("service_name")
        message = obj.get("message") or obj.get("msg") or obj.get("log")
        if not isinstance(service, str) or not service.strip():
            return None, "missing_service"
        if not isinstance(message, str) or not message.strip():
            return None, "missing_message"
        value = obj.get("timestamp")
        if isinstance(value, (int, float)):
            ts = datetime.fromtimestamp(value / 1000, UTC)
        elif value:
            ts = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            ts = ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)
        else:
            ts = datetime.now(UTC)
        lines = message.splitlines()
        stack = len(lines) > 1 and any(
            line.startswith((" ", "\t", "at ", "Caused by:", "Traceback")) for line in lines[1:]
        )
        match = _EXCEPTION.search(message) if stack else None
        return LogRecord(
            timestamp=ts,
            service=service.strip(),
            level=str(obj.get("level") or obj.get("severity") or "UNKNOWN").upper(),
            message=lines[0] if stack else message,
            raw_message=message,
            pod=obj.get("pod"),
            exception_class=match.group(1) if match else None,
        ), None
    except (ValueError, TypeError, OverflowError, UnicodeDecodeError):
        return None, "invalid_record"
