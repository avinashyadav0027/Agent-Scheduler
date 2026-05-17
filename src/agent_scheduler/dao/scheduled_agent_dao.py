from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional
from uuid import UUID

from psycopg2.extras import Json

from agent_scheduler.constants import AgentStatus, SqlQueries
from agent_scheduler.dao.base import BaseDao

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class ScheduledAgentRow:
    agent_id: UUID
    execution_ts: datetime
    payload: Optional[dict[str, Any]]
    shard: Optional[int] = None
    status: Optional[int] = None
    attempts: Optional[int] = None
    last_error: Optional[str] = None


@dataclass(frozen=True)
class StuckRow:
    agent_id: UUID
    execution_ts: datetime
    shard: int


class ScheduledAgentDao(BaseDao):
    """All reads/writes for the `scheduled_agents` table.

    No business logic here — purely SQL-to-Python marshalling.
    """

    # -------------------- writes ------------------------------------------ #

    def insert(
        self,
        *,
        agent_id: UUID,
        execution_ts: datetime,
        shard: int,
        payload: Optional[dict[str, Any]],
    ) -> None:
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.INSERT_SCHEDULED_AGENT,
                {
                    "agent_id": str(agent_id),
                    "execution_ts": execution_ts,
                    "shard": shard,
                    "status": AgentStatus.PENDING.value,
                    "payload": Json(payload) if payload is not None else None,
                },
            )

    def mark_loaded(self, *, agent_id: UUID, execution_ts: datetime) -> None:
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.MARK_LOADED,
                {
                    "agent_id": str(agent_id),
                    "execution_ts": execution_ts,
                    "loaded_status": AgentStatus.LOADED.value,
                    "pending_status": AgentStatus.PENDING.value,
                },
            )

    def bulk_mark_loaded(
        self, items: list[tuple[datetime, UUID]]
    ) -> int:
        if not items:
            return 0
        tuples = tuple((ts, str(aid)) for ts, aid in items)
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.BULK_MARK_LOADED,
                {
                    "items": tuples,
                    "loaded_status": AgentStatus.LOADED.value,
                    "pending_status": AgentStatus.PENDING.value,
                },
            )
            return cur.rowcount

    def mark_enqueued(self, *, agent_id: UUID, execution_ts: datetime) -> None:
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.MARK_ENQUEUED,
                {
                    "agent_id": str(agent_id),
                    "execution_ts": execution_ts,
                    "enqueued_status": AgentStatus.ENQUEUED.value,
                    "loaded_status": AgentStatus.LOADED.value,
                },
            )

    def bulk_mark_enqueued(
        self, items: list[tuple[datetime, UUID]]
    ) -> int:
        if not items:
            return 0
        tuples = tuple((ts, str(aid)) for ts, aid in items)
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.BULK_MARK_ENQUEUED,
                {
                    "items": tuples,
                    "enqueued_status": AgentStatus.ENQUEUED.value,
                    "loaded_status": AgentStatus.LOADED.value,
                },
            )
            return cur.rowcount

    def increment_attempts(
        self, *, agent_id: UUID, execution_ts: datetime
    ) -> None:
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.INCREMENT_ATTEMPTS,
                {
                    "agent_id": str(agent_id),
                    "execution_ts": execution_ts,
                },
            )

    def mark_completed(self, *, agent_id: UUID, execution_ts: datetime) -> None:
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.MARK_COMPLETED,
                {
                    "agent_id": str(agent_id),
                    "execution_ts": execution_ts,
                    "completed_status": AgentStatus.COMPLETED.value,
                },
            )

    def mark_failed(
        self, *, agent_id: UUID, execution_ts: datetime, error: str
    ) -> None:
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.MARK_FAILED,
                {
                    "agent_id": str(agent_id),
                    "execution_ts": execution_ts,
                    "failed_status": AgentStatus.FAILED.value,
                    "error": error[:1000],
                },
            )

    def mark_cancelled(self, *, agent_id: UUID) -> int:
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.MARK_CANCELLED,
                {
                    "agent_id": str(agent_id),
                    "cancelled_status": AgentStatus.CANCELLED.value,
                    "pending_status": AgentStatus.PENDING.value,
                    "loaded_status": AgentStatus.LOADED.value,
                },
            )
            return cur.rowcount

    def ensure_partition(self, day: datetime) -> None:
        with self._db.cursor() as cur:
            cur.execute(SqlQueries.ENSURE_PARTITION, (day.date(),))

    # -------------------- reads ------------------------------------------- #

    def fetch_pending_for_shard(
        self, *, shard: int, window: str, limit: int
    ) -> list[ScheduledAgentRow]:
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.SELECT_PENDING_FOR_SHARD,
                {
                    "shard": shard,
                    "pending_status": AgentStatus.PENDING.value,
                    "window": window,
                    "limit": limit,
                },
            )
            rows = cur.fetchall()
        return [
            ScheduledAgentRow(
                agent_id=row["agent_id"],
                execution_ts=row["execution_ts"],
                payload=row["payload"],
            )
            for row in rows
        ]

    def fetch_by_agent_id(self, agent_id: UUID) -> Optional[ScheduledAgentRow]:
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.SELECT_BY_AGENT_ID,
                {"agent_id": str(agent_id)},
            )
            row = cur.fetchone()
        if row is None:
            return None
        return ScheduledAgentRow(
            agent_id=row["agent_id"],
            execution_ts=row["execution_ts"],
            payload=row["payload"],
            shard=row["shard"],
            status=row["status"],
            attempts=row["attempts"],
            last_error=row["last_error"],
        )

    def fetch_stuck_loaded(
        self, *, threshold: str, limit: int
    ) -> list[StuckRow]:
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.SELECT_STUCK_LOADED,
                {
                    "loaded_status": AgentStatus.LOADED.value,
                    "threshold": threshold,
                    "limit": limit,
                },
            )
            rows = cur.fetchall()
        return [
            StuckRow(
                agent_id=row["agent_id"],
                execution_ts=row["execution_ts"],
                shard=row["shard"],
            )
            for row in rows
        ]

    def fetch_stuck_enqueued(
        self, *, threshold: str, limit: int
    ) -> list[StuckRow]:
        with self._db.cursor() as cur:
            cur.execute(
                SqlQueries.SELECT_STUCK_ENQUEUED,
                {
                    "enqueued_status": AgentStatus.ENQUEUED.value,
                    "threshold": threshold,
                    "limit": limit,
                },
            )
            rows = cur.fetchall()
        return [
            StuckRow(
                agent_id=row["agent_id"],
                execution_ts=row["execution_ts"],
                shard=row["shard"],
            )
            for row in rows
        ]

