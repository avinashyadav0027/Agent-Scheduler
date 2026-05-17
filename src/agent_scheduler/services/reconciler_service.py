from __future__ import annotations

import logging
import time
from typing import Callable

from agent_scheduler.constants import Timing
from agent_scheduler.dao import ScheduledAgentDao
from agent_scheduler.redis_client import SchedulerCache

log = logging.getLogger(__name__)


class ReconcilerService:
    """Periodic safety net for state that fell through the cracks.

    Two scans:
      1. status=LOADED but execution_ts long past   → re-ZADD (dispatcher likely crashed).
      2. status=ENQUEUED but never completed        → re-enqueue (Celery worker died).

    Postgres is the source of truth — anything stuck here is recoverable from PG.
    """

    def __init__(
        self,
        *,
        dao: ScheduledAgentDao,
        cache: SchedulerCache,
        enqueue_fn: Callable[[str], None],
    ) -> None:
        self._dao = dao
        self._cache = cache
        self._enqueue_fn = enqueue_fn

    def run_once(self) -> tuple[int, int]:
        reloaded = self._recover_stuck_loaded()
        re_enqueued = self._recover_stuck_enqueued()
        return reloaded, re_enqueued

    def run_forever(self) -> None:
        log.info(
            "starting reconciler interval=%ss",
            Timing.RECONCILER_INTERVAL_SECONDS,
        )
        while True:
            started = time.monotonic()
            try:
                reloaded, re_enqueued = self.run_once()
                if reloaded or re_enqueued:
                    log.warning(
                        "reconciler recovered loaded=%d enqueued=%d",
                        reloaded, re_enqueued,
                    )
            except Exception:
                log.exception("reconciler cycle failed; continuing")
            elapsed = time.monotonic() - started
            sleep_for = max(0.0, Timing.RECONCILER_INTERVAL_SECONDS - elapsed)
            time.sleep(sleep_for)

    # -------------------- internals --------------------------------------- #

    def _recover_stuck_loaded(self) -> int:
        rows = self._dao.fetch_stuck_loaded(
            threshold=Timing.RECONCILER_LOADED_STUCK_THRESHOLD,
            limit=Timing.RECONCILER_BATCH_LIMIT,
        )
        if not rows:
            return 0
        per_shard: dict[int, list] = {}
        for r in rows:
            per_shard.setdefault(r.shard, []).append((r.agent_id, r.execution_ts))
        self._cache.zadd_bulk_pipelined(per_shard_items=per_shard)
        return len(rows)

    def _recover_stuck_enqueued(self) -> int:
        rows = self._dao.fetch_stuck_enqueued(
            threshold=Timing.RECONCILER_ENQUEUED_STUCK_THRESHOLD,
            limit=Timing.RECONCILER_BATCH_LIMIT,
        )
        if not rows:
            return 0
        for r in rows:
            try:
                self._enqueue_fn(str(r.agent_id))
            except Exception:
                log.exception("reconciler re-enqueue failed agent_id=%s", r.agent_id)
        return len(rows)
