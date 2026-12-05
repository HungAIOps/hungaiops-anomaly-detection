"""Polling of learner state versions."""

from . import metrics


class StateSync:
    """Reload a worker's local miner when its published version changes."""

    def __init__(self, redis, registry):
        self.redis, self.registry = redis, registry
        self.versions: dict[str, int] = {}

    def sync(self) -> None:
        """Check each loaded service and reload changed states."""
        for service in list(self.registry.miners):
            version = int(self.redis.get(f"logminer:drainver:{service}") or 0)
            if self.versions.get(service, 0) != version:
                self.registry.reload(service)
                self.versions[service] = version
                metrics.state_reloads.labels(service).inc()
