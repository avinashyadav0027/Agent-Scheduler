from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path
from typing import Optional
from uuid import UUID

from agent_scheduler.constants import RedisKeys
from agent_scheduler.redis_client.connection import RedisConnection

log = logging.getLogger(__name__)

_LUA_DIR = Path(__file__).resolve().parents[3] / "lua"
_POP_DUE_SCRIPT_PATH = _LUA_DIR / "pop_due.lua"


def _to_score_ms(ts: datetime) -> int:
    return int(ts.timestamp() * 1000)


class SchedulerCache:
    """ZSET-based scheduling index on top of `redis-scheduler`.

    Owns all ZADD/ZREM/Lua interactions. Higher layers (services, dispatchers)
    do not touch redis-py directly.
    """

    def __init__(self, redis_conn: RedisConnection) -> None:
        self._redis = redis_conn
        self._pop_due_sha: Optional[str] = None

    # -------------------- script loading ---------------------------------- #

    def load_scripts(self) -> None:
        if self._pop_due_sha is not None:
            return
        if not _POP_DUE_SCRIPT_PATH.exists():
            raise FileNotFoundError(
                f"pop_due.lua not found at {_POP_DUE_SCRIPT_PATH}"
            )
        script_body = _POP_DUE_SCRIPT_PATH.read_text()
        self._pop_due_sha = self._redis.client().script_load(script_body)
        log.info("loaded pop_due lua sha=%s", self._pop_due_sha)

    # -------------------- write ops --------------------------------------- #

    def zadd_one(
        self, *, shard: int, agent_id: UUID, execution_ts: datetime
    ) -> int:
        return self._redis.client().zadd(
            RedisKeys.shard_key(shard),
            {str(agent_id): _to_score_ms(execution_ts)},
        )

    def zadd_bulk(
        self,
        *,
        shard: int,
        items: list[tuple[UUID, datetime]],
    ) -> int:
        if not items:
            return 0
        mapping = {str(aid): _to_score_ms(ts) for aid, ts in items}
        return self._redis.client().zadd(RedisKeys.shard_key(shard), mapping)

    def zadd_bulk_pipelined(
        self,
        *,
        per_shard_items: dict[int, list[tuple[UUID, datetime]]],
    ) -> int:
        """Pipeline ZADDs across multiple shards in one round trip."""
        total = 0
        pipe = self._redis.client().pipeline(transaction=False)
        for shard, items in per_shard_items.items():
            if not items:
                continue
            mapping = {str(aid): _to_score_ms(ts) for aid, ts in items}
            pipe.zadd(RedisKeys.shard_key(shard), mapping)
            total += len(items)
        pipe.execute()
        return total

    def zrem_from_claimed(self, *, shard: int, agent_id: str) -> int:
        return self._redis.client().zrem(RedisKeys.claimed_key(shard), agent_id)

    def remove_pending(
        self, *, shard: int, agent_id: UUID
    ) -> int:
        """Remove an agent from the main scheduling ZSET (used for cancel)."""
        return self._redis.client().zrem(
            RedisKeys.shard_key(shard), str(agent_id)
        )

    # -------------------- read / pop -------------------------------------- #

    def pop_due(
        self, *, shard: int, now_ms: int, limit: int
    ) -> list[str]:
        if self._pop_due_sha is None:
            self.load_scripts()
        client = self._redis.client()
        try:
            return client.evalsha(
                self._pop_due_sha,
                2,
                RedisKeys.shard_key(shard),
                RedisKeys.claimed_key(shard),
                now_ms,
                limit,
            )
        except Exception as exc:
            if "NOSCRIPT" in str(exc):
                self._pop_due_sha = None
                self.load_scripts()
                return client.evalsha(
                    self._pop_due_sha,
                    2,
                    RedisKeys.shard_key(shard),
                    RedisKeys.claimed_key(shard),
                    now_ms,
                    limit,
                )
            raise

    def scan_stale_claimed(
        self, *, shard: int, older_than_ms: int, limit: int
    ) -> list[str]:
        """Return claimed entries older than the cutoff — used by janitor."""
        return self._redis.client().zrangebyscore(
            RedisKeys.claimed_key(shard),
            min="-inf",
            max=older_than_ms,
            start=0,
            num=limit,
        )

    # -------------------- introspection ----------------------------------- #

    def shard_size(self, shard: int) -> int:
        return self._redis.client().zcard(RedisKeys.shard_key(shard))

    def claimed_size(self, shard: int) -> int:
        return self._redis.client().zcard(RedisKeys.claimed_key(shard))
