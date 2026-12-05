"""Per-service Drain miners and Redis persistence."""

import logging

from drain3 import TemplateMiner
from drain3.persistence_handler import PersistenceHandler
from drain3.template_miner_config import TemplateMinerConfig

from .config import Settings
from .masking import load_masks

logger = logging.getLogger(__name__)


class RedisPersistence(PersistenceHandler):
    """Redis-backed state; read-only instances can never save."""

    def __init__(self, redis, key: str, readonly: bool = False):
        self.redis, self.key, self.readonly = redis, key, readonly

    def load_state(self):
        return self.redis.get(self.key)

    def save_state(self, state):
        if not self.readonly:
            self.redis.set(self.key, state)


class MinerRegistry:
    """Own lazily initialized miners for a single role."""

    def __init__(self, redis, settings: Settings, readonly: bool):
        self.redis, self.settings, self.readonly = redis, settings, readonly
        self.miners: dict[str, TemplateMiner] = {}

    def get(self, service: str) -> TemplateMiner:
        """Get or load a miner using the service's current configuration."""
        if service not in self.miners:
            opts = self.settings.drain_for(service)
            cfg = TemplateMinerConfig()
            cfg.drain_sim_th, cfg.drain_depth = opts.sim_th, opts.depth
            cfg.drain_max_children, cfg.drain_max_clusters = opts.max_children, opts.max_clusters
            cfg.snapshot_interval_minutes = self.settings.snapshot_interval_seconds / 60
            cfg.masking_instructions = load_masks(self.settings.masking_file)
            persistence = RedisPersistence(self.redis, f"logminer:drain:{service}", self.readonly)
            miner = TemplateMiner(persistence, cfg)
            if persistence.load_state():
                drain = miner.drain
                actual = (
                    drain.sim_th,
                    drain.log_cluster_depth,
                    drain.max_children,
                    drain.max_clusters,
                )
                expected = (opts.sim_th, opts.depth, opts.max_children, opts.max_clusters)
                if actual != expected:
                    logger.warning(
                        "Existing Drain settings differ for service %s: state=%s configured=%s",
                        service,
                        actual,
                        expected,
                    )
            self.miners[service] = miner
        return self.miners[service]

    def reload(self, service: str) -> None:
        """Replace a miner after its persisted state changes."""
        old = self.miners.pop(service, None)
        try:
            self.get(service)
        except Exception:
            if old is not None:
                self.miners[service] = old
            raise

    def persist(self) -> None:
        """Persist all learner states before acknowledgement."""
        if not self.readonly:
            for miner in self.miners.values():
                miner.save_state("batch")
