"""Command line entry point."""

import argparse
import json
import logging
from pathlib import Path

from prometheus_client import start_http_server
from redis import Redis

from .config import load_settings
from .consumer import ConsumerLoop
from .miner_registry import MinerRegistry
from .redis_store import RedisStore


class JsonFormatter(logging.Formatter):
    """Format runtime diagnostics as JSON."""

    def format(self, record: logging.LogRecord) -> str:
        return json.dumps(
            {
                "level": record.levelname,
                "logger": record.name,
                "message": record.getMessage(),
                "time": self.formatTime(record),
            }
        )


def main() -> None:
    """Start one worker or learner process."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--role", choices=["worker", "learner"])
    parser.add_argument("--config", type=Path)
    args = parser.parse_args()
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    settings = load_settings(args.config, args.role)
    redis = Redis.from_url(settings.redis_url)
    registry = MinerRegistry(redis, settings, readonly=settings.role == "worker")
    start_http_server(settings.metrics_port)
    ConsumerLoop(settings, registry, RedisStore(redis, settings)).run()
