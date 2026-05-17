from __future__ import annotations

from agent_scheduler.db import DatabaseConnection


class BaseDao:
    """Common base for all DAOs. Owns a reference to the DB connection."""

    def __init__(self, db: DatabaseConnection) -> None:
        self._db = db
