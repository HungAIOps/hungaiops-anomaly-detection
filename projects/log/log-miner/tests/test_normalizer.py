from datetime import UTC, datetime

from log_miner.normalizer import normalize
from log_miner.redis_store import bucket


def test_aliases_and_stack():
    record, reason = normalize(
        {
            "app": "svc",
            "severity": "error",
            "msg": "failed\n  at thing\nCaused by: ValueError",
            "timestamp": 0,
        }
    )
    assert reason is None
    assert (record.service, record.level, record.message, record.exception_class) == (
        "svc",
        "ERROR",
        "failed",
        "ValueError",
    )
    assert record.timestamp == datetime(1970, 1, 1, tzinfo=UTC)


def test_bad_input():
    assert normalize("not json")[0] is None
    assert normalize({"msg": "hello"})[1] == "missing_service"
    assert normalize({"service": "svc"})[1] == "missing_message"


def test_bucket():
    assert bucket(datetime(2026, 12, 5, 10, 1, 59, tzinfo=UTC)) == "202612051001"
