"""Learner slow path."""

from . import metrics
from .models import LogRecord


class Learner:
    """Single writer of service template state and template definitions."""

    def __init__(self, settings, registry, store):
        self.settings, self.registry, self.store = settings, registry, store
        self.changed: set[str] = set()

    def process(self, record: LogRecord, pipe) -> None:
        """Mine a forwarded record and queue metadata and counters."""
        metrics.miss_messages_consumed.inc()
        miner = self.registry.get(record.service)
        result = miner.add_log_message(record.message)
        self.store.record(pipe, record, result["cluster_id"], result["template_mined"], create=True)
        metrics.templates.labels(record.service).set(len(miner.drain.clusters))
        if result["change_type"] in ("cluster_created", "cluster_template_changed"):
            self.store.event(pipe, record, result)
            self.changed.add(record.service)
            if result["change_type"] == "cluster_created":
                metrics.new_templates.labels(record.service).inc()

    def publish_versions(self) -> None:
        """Publish after state and registry writes have succeeded."""
        if self.changed:
            pipe = self.store.client.pipeline()
            for service in self.changed:
                pipe.incr(f"logminer:drainver:{service}")
            pipe.execute()
            self.changed.clear()
