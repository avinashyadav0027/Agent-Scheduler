from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Optional
from uuid import UUID, uuid4

from agent_scheduler.config import SchedulerConfig, get_config
from agent_scheduler.dao import ScheduledAgentDao
from agent_scheduler.redis_client import SchedulerCache
from agent_scheduler.services.sharding import shard_for

log = logging.getLogger(__name__)


class SchedulerService:
    """Public API for scheduling and cancelling agents.

    Holds the write-path orchestration:
      1. INSERT into Postgres.
      2. If execution_ts is inside the hot window, ZADD to Redis immediately
         (so the dispatcher sees it without waiting for the next preloader run)
         and bump status to LOADED.

    Hot-window size is env-driven (SCHEDULER_HOT_WINDOW_SECONDS).
    """

    def __init__(
        self,
        *,
        dao: ScheduledAgentDao,
        cache: SchedulerCache,
        scheduler_cfg: SchedulerConfig | None = None,
    ) -> None:
        self._dao = dao
        self._cache = cache
        self._cfg = scheduler_cfg or get_config().scheduler

    def schedule(
        self,
        *,
        execution_ts: datetime,
        payload: Optional[dict[str, Any]] = None,
        agent_id: Optional[UUID] = None,
    ) -> UUID:
        if execution_ts.tzinfo is None:
            execution_ts = execution_ts.replace(tzinfo=timezone.utc)
        if agent_id is None:
            agent_id = uuid4()

        shard = shard_for(agent_id)
        self._dao.ensure_partition(execution_ts)
        self._dao.insert(
            agent_id=agent_id,
            execution_ts=execution_ts,
            shard=shard,
            payload=payload,
        )

        if self._is_in_hot_window(execution_ts):
            self._cache.zadd_one(
                shard=shard,
                agent_id=agent_id,
                execution_ts=execution_ts,
            )
            self._dao.mark_loaded(agent_id=agent_id, execution_ts=execution_ts)

        log.debug(
            "scheduled agent_id=%s shard=%d execution_ts=%s",
            agent_id, shard, execution_ts.isoformat(),
        )
        return agent_id

    def cancel(self, agent_id: UUID) -> bool:
        """Cancel an agent. Idempotent; returns True if anything changed."""
        row = self._dao.fetch_by_agent_id(agent_id)
        if row is None:
            return False
        shard = row.shard if row.shard is not None else shard_for(agent_id)
        self._cache.remove_pending(shard=shard, agent_id=agent_id)
        return self._dao.mark_cancelled(agent_id=agent_id) > 0

    # -------------------- helpers ----------------------------------------- #

    def _is_in_hot_window(self, execution_ts: datetime) -> bool:
        now = datetime.now(timezone.utc)
        delta = (execution_ts - now).total_seconds()
        return delta <= self._cfg.hot_window_seconds
