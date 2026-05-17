from __future__ import annotations

from agent_scheduler.celery_app import enqueue_agent
from agent_scheduler.dao import ScheduledAgentDao
from agent_scheduler.db import get_database
from agent_scheduler.entrypoints._logging import configure_logging
from agent_scheduler.redis_client import SchedulerCache, get_redis_scheduler
from agent_scheduler.services import ReconcilerService


def main() -> None:
    configure_logging()
    dao = ScheduledAgentDao(get_database())
    cache = SchedulerCache(get_redis_scheduler())
    service = ReconcilerService(dao=dao, cache=cache, enqueue_fn=enqueue_agent)
    service.run_forever()


if __name__ == "__main__":
    main()
