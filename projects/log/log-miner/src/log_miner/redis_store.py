"""Atomic metadata updates and batched Redis output."""

from datetime import UTC, datetime

from .models import LogRecord

UPDATE = """
local key, hb = KEYS[1], KEYS[2]
local ts, level, rank, create, template, exception = unpack(ARGV)
local current = redis.call('GET', hb)
if not current or ts > current then redis.call('SET', hb, ts) end
if key == '' then return 1 end
if create == '0' and redis.call('EXISTS', key) == 0 then return 0 end
if create == '1' then
  redis.call('HSETNX', key, 'template', template)
  redis.call('HSET', key, 'template', template)
end
local first = redis.call('HGET', key, 'first_seen')
local last = redis.call('HGET', key, 'last_seen')
if not first or ts < first then redis.call('HSET', key, 'first_seen', ts) end
if not last or ts > last then redis.call('HSET', key, 'last_seen', ts) end
local levels = {UNKNOWN=0, TRACE=1, DEBUG=2, INFO=3, WARN=4,
                WARNING=4, ERROR=5, CRITICAL=6, FATAL=6}
local old = redis.call('HGET', key, 'level_max')
if not old or tonumber(rank) > (levels[old] or 0) then
  redis.call('HSET', key, 'level_max', level)
end
if exception ~= '' then redis.call('HSET', key, 'exception_class', exception) end
redis.call('HINCRBY', key, 'count', 1)
redis.call('HSET', key, 'status', 'active')
redis.call('HDEL', key, 'retired_at', 'retired_reason')
return 1
"""
LEVELS = {
    "UNKNOWN": 0,
    "TRACE": 1,
    "DEBUG": 2,
    "INFO": 3,
    "WARN": 4,
    "WARNING": 4,
    "ERROR": 5,
    "CRITICAL": 6,
    "FATAL": 6,
}


def timestamp(value: datetime) -> str:
    """Produce sortable UTC timestamps with fixed precision."""
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def bucket(value: datetime, seconds: int = 60) -> str:
    """Get the event-time bucket label."""
    epoch = int(value.timestamp())
    return datetime.fromtimestamp(epoch - epoch % seconds, UTC).strftime("%Y%m%d%H%M")


class RedisStore:
    """Queue counter and metadata writes in a Redis pipeline."""

    def __init__(self, client, settings):
        self.client, self.settings = client, settings
        self.update = client.register_script(UPDATE)

    def record(
        self,
        pipe,
        record: LogRecord,
        cluster_id: int | None = None,
        template: str = "",
        create: bool = False,
    ) -> None:
        """Queue one processed record; callers guarantee worker templates exist."""
        service = record.service
        label = bucket(record.timestamp, self.settings.bucket_seconds)
        counts = f"logminer:cnt:{service}:{label}"
        instances = f"logminer:inst:{service}:{label}"
        key = f"logminer:tpl:{service}:{cluster_id}" if cluster_id is not None else ""
        self.update(
            keys=[key, f"logminer:hb:{service}"],
            args=[
                timestamp(record.timestamp),
                record.level,
                LEVELS.get(record.level, 0),
                int(create),
                template,
                record.exception_class or "",
            ],
            client=pipe,
        )
        pipe.hincrby(counts, "__total__", 1)
        if LEVELS.get(record.level, 0) >= 5:
            pipe.hincrby(counts, "__error__", 1)
        if cluster_id is not None:
            pipe.hincrby(counts, str(cluster_id), 1)
            samples = f"logminer:samples:{service}:{cluster_id}"
            pipe.lpush(samples, (record.raw_message or record.message)[:500])
            pipe.ltrim(samples, 0, 4)
        pipe.expire(counts, self.settings.ttl_seconds)
        if record.pod:
            pipe.sadd(instances, record.pod)
            pipe.expire(instances, self.settings.ttl_seconds)

    def event(self, pipe, record: LogRecord, result: dict) -> None:
        """Queue a template creation or change event."""
        pipe.xadd(
            "logminer:events",
            {
                "service": record.service,
                "cluster_id": result["cluster_id"],
                "template": result["template_mined"],
                "change_type": result["change_type"],
                "ts": timestamp(record.timestamp),
            },
            maxlen=100000,
            approximate=True,
        )
