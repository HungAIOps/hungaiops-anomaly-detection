"""Validated normalized messages passed between roles."""

from datetime import datetime

from pydantic import BaseModel


class LogRecord(BaseModel):
    """A normalized log line with its original message retained for samples."""

    timestamp: datetime
    service: str
    level: str
    message: str
    pod: str | None = None
    exception_class: str | None = None
    raw_message: str | None = None
