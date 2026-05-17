from __future__ import annotations

from functools import lru_cache

from celery import Celery

from agent_scheduler.config import get_config
from agent_scheduler.constants import CeleryNames, Timing


def build_celery_app() -> Celery:
    cfg = get_config()
    app = Celery(
        CeleryNames.APP_NAME,
        broker=cfg.redis_broker.url,
        backend=None,
        include=["agent_scheduler.celery_app.tasks"],
    )
    app.conf.update(
        task_default_queue=CeleryNames.DEFAULT_QUEUE,
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        worker_prefetch_multiplier=cfg.celery.prefetch_multiplier,
        broker_connection_retry_on_startup=True,
        broker_transport_options={
            "visibility_timeout": Timing.CELERY_VISIBILITY_TIMEOUT_SECONDS,
        },
        task_time_limit=Timing.CELERY_TASK_TIME_LIMIT_SECONDS,
        task_soft_time_limit=Timing.CELERY_TASK_SOFT_TIME_LIMIT_SECONDS,
    )
    return app


@lru_cache(maxsize=1)
def get_celery_app() -> Celery:
    return build_celery_app()
