"""Blocking Kafka consumer loop shared by both roles."""

import logging
import signal
import time
from collections import defaultdict

from confluent_kafka import Consumer, KafkaException, Producer
from redis.exceptions import RedisError

from . import metrics
from .learner import Learner
from .models import LogRecord
from .normalizer import normalize
from .retirement import Retirement
from .state_sync import StateSync
from .worker import Worker

logger = logging.getLogger(__name__)


class ConsumerLoop:
    """Process bounded batches and acknowledge only after all outputs succeed."""

    def __init__(self, settings, registry, store):
        self.settings, self.registry, self.store = settings, registry, store
        learner = settings.role == "learner"
        self.consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_brokers,
                "group.id": settings.learner_group if learner else settings.worker_group,
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
            }
        )
        self.producer = None if learner else Producer({"bootstrap.servers": settings.kafka_brokers})
        self.processor = (
            Learner(settings, registry, store)
            if learner
            else Worker(settings, registry, store, self.producer)
        )
        self.sync = StateSync(store.client, registry)
        self.retirement = Retirement(store.client, registry, settings)
        self.batch: list = []
        self.partition_services: dict[int, set[str]] = defaultdict(set)
        self.running = True
        self.delivery_errors: list[str] = []

    def delivered(self, error, message) -> None:
        if error is not None:
            self.delivery_errors.append(str(error))

    def flush(self) -> None:
        """Process pending records, then persist, publish and synchronously commit."""
        if not self.batch:
            return
        start = time.monotonic()
        delay = 0.25
        while True:
            try:
                pipe = self.store.client.pipeline(transaction=True)
                self.delivery_errors.clear()
                if self.producer:
                    # Attach delivery callbacks even if the caller passes only key and value.
                    class CheckedProducer:
                        def __init__(self, producer, callback):
                            self.producer = producer
                            self.callback = callback

                        def produce(self, *args, **kwargs):
                            self.producer.produce(*args, **kwargs, on_delivery=self.callback)

                    self.processor.producer = CheckedProducer(self.producer, self.delivered)
                for message in self.batch:
                    if self.settings.role == "learner":
                        try:
                            record = LogRecord.model_validate_json(message.value())
                        except ValueError:
                            metrics.messages_dropped.labels("invalid_record").inc()
                            continue
                    else:
                        record, reason = normalize(message.value())
                        if record is None:
                            metrics.messages_dropped.labels(reason).inc()
                            continue
                    self.partition_services[message.partition()].add(record.service)
                    self.processor.process(record, pipe)
                if self.settings.role == "learner":
                    self.registry.persist()
                pipe.execute()
                if self.producer:
                    remaining = self.producer.flush(30)
                    if remaining or self.delivery_errors:
                        raise KafkaException(
                            f"Miss delivery failed: {self.delivery_errors}, remaining={remaining}"
                        )
                else:
                    self.processor.publish_versions()
                for message in self.batch:
                    self.consumer.store_offsets(message=message)
                self.consumer.commit(asynchronous=False)
                self.batch.clear()
                metrics.batch_latency.observe(time.monotonic() - start)
                return
            except RedisError:
                metrics.redis_errors.inc()
                logger.exception("Redis unavailable; retrying batch in %.1f seconds", delay)
                time.sleep(delay)
                delay = min(delay * 2, 30)

    def revoke(self, consumer, partitions) -> None:
        """Flush before giving up partitions and remove learner ownership."""
        self.flush()
        if self.settings.role == "learner":
            self.registry.persist()
            for partition in partitions:
                for service in self.partition_services.pop(partition.partition, set()):
                    self.registry.miners.pop(service, None)

    def assign(self, consumer, partitions) -> None:
        """New owners lazily load state when their first record arrives."""
        logger.info("Assigned partitions: %s", partitions)

    def run(self) -> None:
        """Consume until SIGTERM/SIGINT, flushing pending work on shutdown."""

        def stop(signum, frame):
            self.running = False

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        topic = (
            self.settings.miss_topic if self.settings.role == "learner" else self.settings.raw_topic
        )
        self.consumer.subscribe([topic], on_assign=self.assign, on_revoke=self.revoke)
        last_batch = last_sync = last_sweep = time.monotonic()
        try:
            while self.running:
                message = self.consumer.poll(0.2)
                if message is not None:
                    if message.error():
                        logger.warning("Kafka consumer error: %s", message.error())
                    else:
                        metrics.messages_consumed.inc()
                        self.batch.append(message)
                now = time.monotonic()
                if self.batch and (
                    len(self.batch) >= self.settings.batch_size
                    or now - last_batch >= self.settings.batch_seconds
                ):
                    self.flush()
                    last_batch = now
                try:
                    if (
                        self.settings.role == "worker"
                        and now - last_sync >= self.settings.state_sync_interval_seconds
                    ):
                        self.sync.sync()
                        last_sync = now
                    if (
                        self.settings.role == "learner"
                        and now - last_sweep >= self.settings.retire_sweep_interval_seconds
                    ):
                        self.retirement.sweep()
                        last_sweep = now
                except RedisError:
                    metrics.redis_errors.inc()
                    logger.exception("Redis maintenance failed")
                    time.sleep(1)
        finally:
            self.flush()
            if self.settings.role == "learner":
                self.registry.persist()
            self.consumer.close()
