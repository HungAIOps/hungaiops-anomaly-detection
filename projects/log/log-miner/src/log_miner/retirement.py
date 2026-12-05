"""Retire inactive and evicted registry entries without deleting state."""

import logging
from datetime import UTC, datetime, timedelta

from . import metrics
from .redis_store import timestamp

logger = logging.getLogger(__name__)
RETIRE = """
local status = redis.call('HGET', KEYS[1], 'status')
local seen = redis.call('HGET', KEYS[1], 'last_seen')
if status == 'retired' or not seen then return 0 end
if ARGV[1] == 'inactive' and seen >= ARGV[2] then return 0 end
redis.call('HSET', KEYS[1], 'status', 'retired', 'retired_at', ARGV[3], 'retired_reason', ARGV[1])
return 1
"""


class Retirement:
    """Reconcile Redis registry with the learner's live clusters."""

    def __init__(self, redis, registry, settings):
        self.redis, self.registry, self.settings = redis, registry, settings
        self.retire = redis.register_script(RETIRE)

    def sweep(self) -> None:
        """SCAN owned services and retire inactive or evicted clusters."""
        now = datetime.now(UTC)
        cutoff = timestamp(now - timedelta(seconds=self.settings.template_retire_after_seconds))
        for service, miner in list(self.registry.miners.items()):
            live = {str(cluster.cluster_id) for cluster in miner.drain.clusters}
            for key in self.redis.scan_iter(match=f"logminer:tpl:{service}:*"):
                key_text = key.decode() if isinstance(key, bytes) else key
                cluster_id = key_text.rsplit(":", 1)[-1]
                reason = "evicted" if cluster_id not in live else "inactive"
                if self.retire(keys=[key], args=[reason, cutoff, timestamp(now)]):
                    metrics.retired_templates.labels(service, reason).inc()
                    if reason == "evicted":
                        metrics.evicted_templates.labels(service).inc()
                        logger.warning(
                            "Drain cluster evicted: service=%s cluster=%s", service, cluster_id
                        )
