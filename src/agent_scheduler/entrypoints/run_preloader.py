from __future__ import annotations

from agent_scheduler.dao import ScheduledAgentDao
from agent_scheduler.db import get_database
from agent_scheduler.entrypoints._logging import configure_logging
from agent_scheduler.redis_client import SchedulerCache, get_redis_scheduler
from agent_scheduler.services import PreloaderService


def main() -> None:
    configure_logging()
    dao = ScheduledAgentDao(get_database())
    cache = SchedulerCache(get_redis_scheduler())
    service = PreloaderService(dao=dao, cache=cache)
    service.run_forever()


if __name__ == "__main__":
    main()
