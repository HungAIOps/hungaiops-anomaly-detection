# log-miner

`log-miner` mines log templates and counts them. It does not detect anomalies or call an LLM.

```text
raw-logs (any partitioning, e.g. by pod)
    |
+---+-----------+-----------+
v               v           v
Worker 1     Worker 2    Worker N     fast path: normalize, mask,
(read-only   (read-only  (read-only   extract, match() against local copy
 miners)      miners)     miners)     HIT  -> write counters directly
    |            |           |        MISS -> publish to log-misses
    +------------+-----------+
                 | MISS
                 v
          log-misses topic (message key = service)
                 |
                 v
          Learner (one owner per service via consumer group)
          add_log_message, assigns IDs, persists Drain3 state,
          writes tpl:/events, writes counters for the lines it handles,
          runs retirement sweeps
                 |
                 v
          INCR logminer:drainver:{service}  -> workers reload that
          service's state from Redis
```

Workers in one consumer group share raw partitions, with no service partitioning requirement. Learners in a separate group share `log-misses`; stable service keys and a fixed partition count ensure one owner and state writer per service. Do not increase the miss topic's partition count while processing: Kafka's key-to-partition mapping can change and violate single ownership. Workers only read Drain state and never count a forwarded miss. Both roles require identical masking and service settings.

## Run

Install Python 3.11+, then `pip install -e '.[test]'`. Start services using `docker compose up --build --scale worker=2`; the learner metrics endpoint is at `localhost:8001/metrics`. Run `python scripts/generate_logs.py` on the host after installing the package. Run tests using `pytest` (integration tests require the compose stack). For production, create the Kafka topics with an appropriate fixed partition count and configure the advertised broker addresses.

Run directly with `log-miner --role worker` or `log-miner --role learner`, optionally passing `--config config.yaml`. The supplied [config.yaml](config.yaml) is a template containing all current defaults; the Compose services use environment variables unless you mount the file and pass `--config`. YAML keys correspond to settings; environment variables prefixed `LOGMINER_` override YAML, and CLI role overrides both. Nested environment values are JSON (for example `LOGMINER_DRAIN='{"sim_th":0.6}'`). Default broker is `localhost:9092`, Redis is `redis://localhost:6379/0`, topics are `raw-logs` and `log-misses`. Metrics port defaults to 8000. `mine_levels`, `batch_size`, `batch_seconds`, `ttl_seconds`, `bucket_seconds`, `state_sync_interval_seconds`, `snapshot_interval_seconds`, `full_search_strategy`, `template_retire_after_seconds`, and `retire_sweep_interval_seconds` are configurable. Buckets default to 60 seconds and TTL to eight days. Timestamps are UTC; numeric timestamps are epoch milliseconds. Missing timestamps use arrival time.

Default masks cover UUIDs, IPs, timestamps, hex IDs and paths. Drain3 may still generalize numeric tokens while mining templates. Set `masking_file` to a YAML list of `{regex_pattern: ..., mask_with: ...}` entries to replace the defaults. A multi-line stack trace is mined using its first line and preserves an exception class if found.

Example config:

```yaml
drain:
  sim_th: 0.5
  depth: 4
  max_children: 100
  max_clusters: 1000
service_overrides:
  payment-service:
    sim_th: 0.6
    max_clusters: 2000
```

A higher `sim_th` (for example 0.5 to 0.6) generally reduces over-generalization but creates more clusters. Compare representative messages and resulting templates for each service, then adjust based on unwanted merges versus cluster growth. The learner warns if settings differ from the loaded state. Retirement is soft: stale or evicted templates remain in the registry, and log-sentinel should ignore `status=retired`. Inactive templates can reactivate when matched. Evicted formats receive new IDs. `max_clusters` bounds live Drain clusters.

## Redis contract

All keys start with `logminer:`. Event timestamps select buckets; metadata timestamps use fixed-width UTC ISO8601.

| Key | Type | Contents |
| --- | --- | --- |
| `tpl:{service}:{cluster_id}` | hash | template, first_seen, last_seen, count, level_max, optional exception_class, status, optional retired_at and retired_reason |
| `samples:{service}:{cluster_id}` | list | last five messages, truncated to 500 characters |
| `cnt:{service}:{yyyymmddHHMM}` | hash | cluster counts, `__total__`, `__error__`; TTL |
| `inst:{service}:{yyyymmddHHMM}` | set | pod names; TTL |
| `events` | stream | service, cluster_id, template, change_type, ts; approximate max length 100000 |
| `hb:{service}` | string | latest event timestamp |
| `drain:{service}` | string | learner's Drain3 snapshot |
| `drainver:{service}` | string | version incremented after state and template writes |

Delivery is at least once: counters may double count on retries or rebalances. State and registry writes precede version publication and Kafka commits; a miss is committed by the worker only after Redis and producer delivery succeed.
