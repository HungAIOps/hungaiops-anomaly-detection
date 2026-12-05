"""Prometheus instruments for both process roles."""

from prometheus_client import Counter, Gauge, Histogram

messages_consumed = Counter("messages_consumed_total", "Consumed Kafka messages")
messages_dropped = Counter("messages_dropped_total", "Dropped messages", ["reason"])
templates = Gauge("templates_total", "Live templates", ["service"])
new_templates = Counter("new_templates_total", "New templates", ["service"])
batch_latency = Histogram("batch_latency_seconds", "Batch processing time")
redis_errors = Counter("redis_errors_total", "Redis failures")
consumer_lag = Gauge("consumer_lag", "Consumer lag", ["topic", "partition"])
match_hits = Counter("match_hits_total", "Worker matches", ["service"])
match_misses = Counter("match_misses_total", "Worker misses", ["service"])
state_reloads = Counter("state_reloads_total", "Worker state reloads", ["service"])
retired_templates = Counter("retired_templates_total", "Retired templates", ["service", "reason"])
evicted_templates = Counter("evicted_templates_total", "Evicted templates", ["service"])
miss_messages_consumed = Counter("miss_messages_consumed_total", "Learner misses consumed")
