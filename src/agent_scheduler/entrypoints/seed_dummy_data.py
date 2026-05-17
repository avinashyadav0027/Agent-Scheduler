"""Seed the scheduler with dummy agents for local testing.

Usage:
    python -m agent_scheduler.entrypoints.seed_dummy_data --count 100

Behavior:
    - Schedules each agent at `now + delay_seconds + jitter` (small ± jitter
      so they don't all hit the same millisecond).
    - Default `delay_seconds` comes from `SCHEDULER_SEED_DELAY_SECONDS` env var
      (default 120 = 2 minutes from now).
    - Override on the CLI with `--delay-seconds N`.
    - Override jitter spread with `--jitter-seconds N` (default ±5s).
"""
from __future__ import annotations

import argparse
import random
from datetime import datetime, timedelta, timezone

from agent_scheduler.config import get_config
from agent_scheduler.dao import ScheduledAgentDao
from agent_scheduler.db import get_database
from agent_scheduler.entrypoints._logging import configure_logging
from agent_scheduler.redis_client import SchedulerCache, get_redis_scheduler
from agent_scheduler.services import SchedulerService


def main() -> None:
    configure_logging()
    cfg = get_config().scheduler

    parser = argparse.ArgumentParser(description="Seed dummy scheduled agents.")
    parser.add_argument("--count", type=int, default=50)
    parser.add_argument(
        "--delay-seconds",
        type=int,
        default=cfg.seed_delay_seconds,
        help="Schedule each agent at now + delay (default from SCHEDULER_SEED_DELAY_SECONDS).",
    )
    parser.add_argument(
        "--jitter-seconds",
        type=float,
        default=5.0,
        help="Spread agents over ± this many seconds around the target time.",
    )
    args = parser.parse_args()

    dao = ScheduledAgentDao(get_database())
    cache = SchedulerCache(get_redis_scheduler())
    service = SchedulerService(dao=dao, cache=cache)

    now = datetime.now(timezone.utc)
    target = now + timedelta(seconds=args.delay_seconds)

    ids = []
    for i in range(args.count):
        offset = random.uniform(-args.jitter_seconds, args.jitter_seconds)
        ts = target + timedelta(seconds=offset)
        agent_id = service.schedule(
            execution_ts=ts,
            payload={"index": i, "kind": "dummy"},
        )
        ids.append((agent_id, ts))

    print(
        f"seeded {len(ids)} agents — target time ~{target.isoformat()} "
        f"(± {args.jitter_seconds}s jitter)"
    )
    for agent_id, ts in ids[:5]:
        print(f"  agent_id={agent_id} execution_ts={ts.isoformat()}")
    if len(ids) > 5:
        print(f"  ... and {len(ids) - 5} more")


if __name__ == "__main__":
    main()
