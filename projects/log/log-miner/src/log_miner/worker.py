"""Worker fast path."""

from . import metrics
from .models import LogRecord


class Worker:
    """Match against read-only miners and forward unmatched messages."""

    def __init__(self, settings, registry, store, producer):
        self.settings, self.registry, self.store, self.producer = (
            settings,
            registry,
            store,
            producer,
        )

    def process(self, record: LogRecord, pipe) -> None:
        """Queue a hit or send a miss without counting it."""
        if record.level not in self.settings.mine_levels:
            self.store.record(pipe, record)
            return
        miner = self.registry.get(record.service)
        cluster = miner.match(
            record.message, full_search_strategy=self.settings.full_search_strategy
        )
        if cluster is None:
            metrics.match_misses.labels(record.service).inc()
            self.producer.produce(
                self.settings.miss_topic,
                key=record.service.encode(),
                value=record.model_dump_json().encode(),
            )
        else:
            metrics.match_hits.labels(record.service).inc()
            self.store.record(pipe, record, cluster.cluster_id)
