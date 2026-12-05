"""Compose smoke test; run with LOGMINER_INTEGRATION=1 and two workers."""

import json
import os
import time
import uuid
from datetime import UTC, datetime

import pytest

pytestmark = pytest.mark.integration


def test_two_workers_share_template_ids():
    if os.getenv("LOGMINER_INTEGRATION") != "1":
        pytest.skip("requires the running compose stack with two workers")
    from confluent_kafka import Producer
    from redis import Redis

    redis = Redis.from_url(os.getenv("LOGMINER_REDIS_URL", "redis://localhost:6379/0"))
    producer = Producer(
        {"bootstrap.servers": os.getenv("LOGMINER_KAFKA_BROKERS", "localhost:9092")}
    )
    service = f"integration-{uuid.uuid4().hex}"
    record = {
        "timestamp": datetime.now(UTC).isoformat(),
        "service": service,
        "level": "ERROR",
        "message": "integration stable example",
    }
    for partition in (0, 1):
        producer.produce("raw-logs", partition=partition, value=json.dumps(record))
    assert producer.flush(20) == 0
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        keys = list(redis.scan_iter(match=f"logminer:tpl:{service}:*"))
        if len(keys) == 1 and int(redis.hget(keys[0], "count") or 0) >= 2:
            return
        time.sleep(0.5)
    pytest.fail("Expected both raw partitions to converge on one template")
