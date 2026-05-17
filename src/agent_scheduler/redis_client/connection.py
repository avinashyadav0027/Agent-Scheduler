from __future__ import annotations

import logging
import threading
from typing import Optional

import redis

from agent_scheduler.config import RedisSchedulerConfig, get_config

log = logging.getLogger(__name__)


class RedisConnection:
    """Thin wrapper around a redis-py connection pool.

    Holds a single client instance. Use `client()` to get the underlying
    `redis.Redis` for ad-hoc operations; higher-level wrappers like
    `SchedulerCache` compose this class.
    """

    _instance: Optional["RedisConnection"] = None
    _instance_lock = threading.Lock()

    def __init__(self, cfg: RedisSchedulerConfig) -> None:
        self._cfg = cfg
        self._client: Optional[redis.Redis] = None

    @classmethod
    def get_instance(cls) -> "RedisConnection":
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = RedisConnection(get_config().redis_scheduler)
                    cls._instance.connect()
        return cls._instance

    def connect(self) -> None:
        if self._client is not None:
            return
        log.info(
            "initializing redis client host=%s port=%s db=%s",
            self._cfg.host, self._cfg.port, self._cfg.db,
        )
        pool = redis.ConnectionPool(
            host=self._cfg.host,
            port=self._cfg.port,
            db=self._cfg.db,
            max_connections=self._cfg.max_connections,
            socket_timeout=self._cfg.socket_timeout_seconds,
            decode_responses=True,
        )
        self._client = redis.Redis(connection_pool=pool)

    def client(self) -> redis.Redis:
        if self._client is None:
            self.connect()
        return self._client

    def close(self) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None


def get_redis_scheduler() -> RedisConnection:
    return RedisConnection.get_instance()
