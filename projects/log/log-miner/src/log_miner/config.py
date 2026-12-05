"""Configuration shared by both roles."""

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class DrainSettings(BaseModel):
    """Drain tree settings for one service."""

    sim_th: float = Field(default=0.4, ge=0, le=1)
    depth: int = Field(default=4, ge=3)
    max_children: int = Field(default=100, ge=1)
    max_clusters: int = Field(default=1000, ge=1)


class Settings(BaseSettings):
    """Runtime settings; environment values use the LOGMINER_ prefix."""

    model_config = SettingsConfigDict(env_prefix="LOGMINER_", extra="ignore")
    role: Literal["worker", "learner"] = "worker"
    kafka_brokers: str = "localhost:9092"
    raw_topic: str = "raw-logs"
    miss_topic: str = "log-misses"
    worker_group: str = "log-miner-workers"
    learner_group: str = "log-miner-learners"
    redis_url: str = "redis://localhost:6379/0"
    bucket_seconds: Literal[60] = 60
    ttl_seconds: int = Field(default=691200, ge=1)
    batch_size: int = Field(default=500, ge=1)
    batch_seconds: float = Field(default=1, gt=0)
    mine_levels: set[str] = {"UNKNOWN", "INFO", "WARN", "WARNING", "ERROR", "CRITICAL", "FATAL"}
    masking_file: Path | None = None
    state_sync_interval_seconds: float = Field(default=5, gt=0)
    full_search_strategy: Literal["never", "fallback", "always"] = "fallback"
    snapshot_interval_seconds: int = Field(default=60, ge=1)
    drain: DrainSettings = DrainSettings()
    service_overrides: dict[str, dict] = {}
    template_retire_after_seconds: int = Field(default=604800, ge=1)
    retire_sweep_interval_seconds: int = Field(default=3600, ge=1)
    metrics_port: int = Field(default=8000, ge=1, le=65535)

    def drain_for(self, service: str) -> DrainSettings:
        """Merge service overrides with global settings."""
        return DrainSettings.model_validate(
            self.drain.model_dump() | self.service_overrides.get(service, {})
        )


def load_settings(path: Path | None = None, role: str | None = None) -> Settings:
    """Load YAML defaults, then environment, then the explicit role."""
    values = yaml.safe_load(path.read_text()) or {} if path else {}
    # BaseSettings init arguments take precedence over environment, so explicitly merge sources.
    defaults = Settings(**values)
    env = Settings()
    import os

    for name in Settings.model_fields:
        if f"LOGMINER_{name.upper()}" in os.environ:
            setattr(defaults, name, getattr(env, name))
    if role:
        defaults.role = role
    return defaults
