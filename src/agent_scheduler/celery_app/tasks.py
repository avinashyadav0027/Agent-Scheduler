from __future__ import annotations

import logging
import time
from uuid import UUID

from celery.exceptions import SoftTimeLimitExceeded

from agent_scheduler.celery_app.app import get_celery_app
from agent_scheduler.constants import AgentStatus, CeleryNames, Timing
from agent_scheduler.dao import ScheduledAgentDao
from agent_scheduler.db import get_database

log = logging.getLogger(__name__)

app = get_celery_app()


class TransientError(Exception):
    """Marker for retryable errors. Distinct from terminal failures."""


def _dao() -> ScheduledAgentDao:
    return ScheduledAgentDao(get_database())


def _execute_agent_logic(agent_id: UUID, payload: dict | None) -> None:
    """Stub for the real agent execution.

    In production this is where you'd call out to your agent runtime,
    LLM provider, downstream service, etc. For now we just sleep briefly
    to simulate work.
    """
    log.info("running agent agent_id=%s payload=%s", agent_id, payload)
    time.sleep(0.05)


@app.task(
    name=CeleryNames.RUN_AGENT_TASK,
    bind=True,
    autoretry_for=(TransientError,),
    max_retries=Timing.MAX_TASK_RETRIES,
    retry_backoff=True,
    retry_backoff_max=30,
    retry_jitter=True,
)
def run_agent(self, agent_id_str: str) -> None:
    agent_id = UUID(agent_id_str)
    dao = _dao()

    row = dao.fetch_by_agent_id(agent_id)
    if row is None:
        log.warning("agent_id=%s not found in PG; nothing to do", agent_id)
        return

    if row.status == AgentStatus.COMPLETED.value:
        log.info("agent_id=%s already completed; idempotent no-op", agent_id)
        return
    if row.status == AgentStatus.CANCELLED.value:
        log.info("agent_id=%s cancelled; skipping", agent_id)
        return

    dao.increment_attempts(agent_id=agent_id, execution_ts=row.execution_ts)

    try:
        _execute_agent_logic(agent_id, row.payload)
    except SoftTimeLimitExceeded:
        dao.mark_failed(
            agent_id=agent_id,
            execution_ts=row.execution_ts,
            error="soft_time_limit_exceeded",
        )
        return
    except TransientError:
        raise
    except Exception as exc:
        dao.mark_failed(
            agent_id=agent_id,
            execution_ts=row.execution_ts,
            error=str(exc),
        )
        return

    dao.mark_completed(agent_id=agent_id, execution_ts=row.execution_ts)


def enqueue_agent(agent_id_str: str) -> None:
    """Dispatcher / reconciler hand-off into Celery."""
    run_agent.apply_async(
        args=[agent_id_str],
        queue=CeleryNames.DEFAULT_QUEUE,
    )
