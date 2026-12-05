from datetime import UTC, datetime, timedelta

import fakeredis
from log_miner.config import Settings
from log_miner.learner import Learner
from log_miner.miner_registry import MinerRegistry
from log_miner.models import LogRecord
from log_miner.redis_store import RedisStore
from log_miner.retirement import Retirement
from log_miner.state_sync import StateSync
from log_miner.worker import Worker


def test_worker_learner_and_sync():
    redis = fakeredis.FakeRedis()
    settings = Settings()
    store = RedisStore(redis, settings)
    learner_registry = MinerRegistry(redis, settings, False)
    worker_registry = MinerRegistry(redis, settings, True)

    class Producer:
        def __init__(self):
            self.messages = []

        def produce(self, topic, key, value):
            self.messages.append((topic, key, value))

    producer = Producer()
    worker = Worker(settings, worker_registry, store, producer)
    learner = Learner(settings, learner_registry, store)
    record = LogRecord(
        timestamp=datetime.now(UTC), service="svc", level="ERROR", message="timeout from 10.0.0.1"
    )
    pipe = redis.pipeline()
    worker.process(record, pipe)
    pipe.execute()
    assert len(producer.messages) == 1
    assert not list(redis.scan_iter(match="logminer:cnt:*"))
    pipe = redis.pipeline()
    learner.process(record, pipe)
    learner_registry.persist()
    assert redis.get("logminer:drainver:svc") is None
    pipe.execute()
    assert redis.exists("logminer:tpl:svc:1")
    learner.publish_versions()
    StateSync(redis, worker_registry).sync()
    pipe = redis.pipeline()
    worker.process(record, pipe)
    pipe.execute()
    assert redis.hget("logminer:tpl:svc:1", "count") == b"2"
    assert len(producer.messages) == 1


def test_monotonic_and_retirement():
    redis = fakeredis.FakeRedis()
    settings = Settings(template_retire_after_seconds=10)
    store = RedisStore(redis, settings)
    registry = MinerRegistry(redis, settings, False)
    learner = Learner(settings, registry, store)
    now = datetime.now(UTC)
    record = LogRecord(
        timestamp=now - timedelta(seconds=30), service="svc", level="ERROR", message="hello world"
    )
    pipe = redis.pipeline()
    learner.process(record, pipe)
    pipe.execute()
    Retirement(redis, registry, settings).sweep()
    assert redis.hget("logminer:tpl:svc:1", "status") == b"retired"
    pipe = redis.pipeline()
    store.record(pipe, record.model_copy(update={"timestamp": now}), 1)
    pipe.execute()
    pipe = redis.pipeline()
    store.record(pipe, record, 1)
    pipe.execute()
    assert redis.hget("logminer:tpl:svc:1", "status") == b"active"
    assert redis.get("logminer:hb:svc") == redis.hget("logminer:tpl:svc:1", "last_seen")


def test_overrides():
    redis = fakeredis.FakeRedis()
    settings = Settings(service_overrides={"svc": {"sim_th": 0.7, "max_clusters": 3}})
    drain = MinerRegistry(redis, settings, False).get("svc").drain
    assert drain.sim_th == 0.7 and drain.max_clusters == 3
