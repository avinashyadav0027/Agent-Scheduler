from __future__ import annotations

import logging
import time
from typing import Callable

from agent_scheduler.constants import Timing
from agent_scheduler.redis_client import SchedulerCache

log = logging.getLogger(__name__)


class DispatcherService:
    """Pops due agents from a single Redis shard and hands them to Celery.

    One dispatcher process owns one shard. Polling cadence is
    DISPATCHER_POLL_INTERVAL_SECONDS (50ms by default).

    The Celery enqueue function is injected so this class has zero coupling
    to the Celery task module — that keeps tests and entrypoint wiring clean.
    """

    def __init__(
        self,
        *,
        shard: int,
        cache: SchedulerCache,
        enqueue_fn: Callable[[str], None],
    ) -> None:
        self._shard = shard
        self._cache = cache
        self._enqueue_fn = enqueue_fn

    def run_forever(self) -> None:
        self._cache.load_scripts()
        log.info(
            "starting dispatcher shard=%d poll_ms=%.0f",
            self._shard,
            Timing.DISPATCHER_POLL_INTERVAL_SECONDS * 1000,
        )
        while True:
            try:
                popped = self._poll_once()
            except Exception:
                log.exception("dispatcher loop error shard=%d", self._shard)
                popped = 0
            sleep_for = (
                0
                if popped >= Timing.DISPATCHER_POP_LIMIT
                else Timing.DISPATCHER_POLL_INTERVAL_SECONDS
            )
            time.sleep(sleep_for)

    def _poll_once(self) -> int:
        now_ms = int(time.time() * 1000)
        due_ids = self._cache.pop_due(
            shard=self._shard,
            now_ms=now_ms,
            limit=Timing.DISPATCHER_POP_LIMIT,
        )
        if not due_ids:
            return 0

        for agent_id in due_ids:
            try:
                self._enqueue_fn(agent_id)
                self._cache.zrem_from_claimed(shard=self._shard, agent_id=agent_id)
            except Exception:
                log.exception(
                    "enqueue failed shard=%d agent_id=%s — janitor will recover",
                    self._shard, agent_id,
                )
        return len(due_ids)
