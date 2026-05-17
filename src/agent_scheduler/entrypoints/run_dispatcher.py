from __future__ import annotations

import argparse

from agent_scheduler.celery_app import enqueue_agent
from agent_scheduler.constants import Timing
from agent_scheduler.entrypoints._logging import configure_logging
from agent_scheduler.redis_client import SchedulerCache, get_redis_scheduler
from agent_scheduler.services import DispatcherService


def main() -> None:
    configure_logging()
    parser = argparse.ArgumentParser(description="Run a dispatcher for a single shard.")
    parser.add_argument(
        "--shard",
        type=int,
        required=True,
        help=f"Shard index in [0, {Timing.SHARD_COUNT - 1}].",
    )
    args = parser.parse_args()
    if not (0 <= args.shard < Timing.SHARD_COUNT):
        parser.error(f"--shard must be in [0, {Timing.SHARD_COUNT - 1}]")

    cache = SchedulerCache(get_redis_scheduler())
    service = DispatcherService(
        shard=args.shard,
        cache=cache,
        enqueue_fn=enqueue_agent,
    )
    service.run_forever()


if __name__ == "__main__":
    main()
