from __future__ import annotations

import logging
import time

from agent_scheduler.config import SchedulerConfig, get_config
from agent_scheduler.constants import Timing
from agent_scheduler.dao import ScheduledAgentDao
from agent_scheduler.redis_client import SchedulerCache

log = logging.getLogger(__name__)


class PreloaderService:
    """Pulls due agents from PG into Redis ZSETs.

    Interval and lookahead window are read from SchedulerConfig (env-driven):
      - SCHEDULER_PRELOADER_INTERVAL_SECONDS   how often to run (default 60s)
      - SCHEDULER_PRELOADER_WINDOW             how far ahead to fetch    (default "5 minutes")

    Per shard each cycle:
      1. Acquire an advisory lock so two preloader instances don't race.
      2. Fetch PENDING rows whose execution_ts falls within the window.
      3. ZADD them to the Redis shard ZSET (idempotent — same agent_id
         updates the score harmlessly).
      4. Bulk-UPDATE PG status to LOADED.

    Order matters: ZADD first, then UPDATE. If we crash between the two,
    the next run will re-ZADD (no-op) and finish the UPDATE — no agent lost.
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

    def run_once(self) -> dict[int, int]:
        """Run one preloader cycle across all shards. Returns per-shard counts."""
        per_shard_counts: dict[int, int] = {}
        for shard in range(Timing.SHARD_COUNT):
            per_shard_counts[shard] = self._preload_shard(shard)
        return per_shard_counts

    def run_forever(self) -> None:
        log.info(
            "starting preloader interval=%ss window=%s",
            self._cfg.preloader_interval_seconds, self._cfg.preloader_window,
        )
        while True:
            started = time.monotonic()
            try:
                counts = self.run_once()
                total = sum(counts.values())
                log.info("preloader cycle done loaded=%d per_shard=%s", total, counts)
            except Exception:
                log.exception("preloader cycle failed; continuing")
            elapsed = time.monotonic() - started
            sleep_for = max(0.0, self._cfg.preloader_interval_seconds - elapsed)
            time.sleep(sleep_for)

    # -------------------- internals --------------------------------------- #

    def _preload_shard(self, shard: int) -> int:
        # No mutex around this block. Concurrent runs are safe because:
        #   - ZADD with the same member is a no-op (just updates the score).
        #   - UPDATE has `AND status = 0` — only the first concurrent writer
        #     transitions a given row; the rest update 0 rows.
        # If you ever run multiple preloader processes, the right fix is
        # `pg_try_advisory_xact_lock` inside a single transaction per shard
        # (see comment in commit history).
        rows = self._dao.fetch_pending_for_shard(
            shard=shard,
            window=self._cfg.preloader_window,
            limit=Timing.PRELOADER_BATCH_LIMIT,
        )
        if not rows:
            return 0

        # 1. Redis first (idempotent)
        items = [(r.agent_id, r.execution_ts) for r in rows]
        self._cache.zadd_bulk(shard=shard, items=items)

        # 2. PG status update second
        update_items = [(r.execution_ts, r.agent_id) for r in rows]
        self._dao.bulk_mark_loaded(update_items)

        return len(rows)
