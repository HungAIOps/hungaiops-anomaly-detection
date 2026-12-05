"""Exercise service similarity thresholds against representative log lines."""

import pytest
from log_miner.config import Settings
from log_miner.miner_registry import MinerRegistry


class MemoryRedis:
    """Provide the state operations needed by a learner miner."""

    def __init__(self) -> None:
        self.values: dict[str, bytes] = {}

    def get(self, key: str) -> bytes | None:
        return self.values.get(key)

    def set(self, key: str, value: bytes) -> None:
        self.values[key] = value


@pytest.mark.parametrize(
    ("threshold", "expected_ids", "expected_templates"),
    [
        (
            0.5,
            [1, 1, 1, 1, 2],
            {1: "request failed during <*> <*>", 2: "connection opened for database client"},
        ),
        (
            0.8,
            [1, 1, 2, 1, 3],
            {
                1: "request failed during payment <*>",
                2: "request failed during checkout invalid",
                3: "connection opened for database client",
            },
        ),
    ],
)
def test_service_similarity_controls_template_grouping(
    threshold: float, expected_ids: list[int], expected_templates: dict[int, str]
) -> None:
    """A stricter threshold separates a message matching only three of five tokens."""
    settings = Settings(service_overrides={"payments": {"sim_th": threshold}})
    miner = MinerRegistry(MemoryRedis(), settings, readonly=False).get("payments")
    messages = [
        "request failed during payment timeout",
        "request failed during payment refused",
        "request failed during checkout invalid",
        "request failed during payment timeout",
        "connection opened for database client",
    ]

    results = [miner.add_log_message(message) for message in messages]

    assert [result["cluster_id"] for result in results] == expected_ids
    assert {cluster.cluster_id: cluster.get_template() for cluster in miner.drain.clusters} == (
        expected_templates
    )
