from __future__ import annotations

import logging
import queue
import threading
from contextlib import contextmanager
from typing import Iterator, Optional

import psycopg2
from psycopg2.extras import RealDictCursor

from agent_scheduler.config import AppConfig, get_config

log = logging.getLogger(__name__)


class GeventSafePool:
    """A gevent + thread-safe connection pool for psycopg2.

    psycopg2's built-in ThreadedConnectionPool keys connections by thread id.
    Under gevent all greenlets share one OS thread, so multiple greenlets
    end up assigned the same connection (corruption + `PoolError: trying to
    put unkeyed connection`).

    This pool stores idle connections in `queue.Queue`. After
    `gevent.monkey.patch_all()` the stdlib Queue uses gevent's primitives
    and yields cleanly to the scheduler when blocked. Outside gevent it
    falls back to plain threading locks. Either way, each call to
    `getconn()` returns a *distinct* connection.
    """

    def __init__(
        self,
        *,
        minconn: int,
        maxconn: int,
        dsn: str,
        options: str = "",
    ) -> None:
        if minconn > maxconn:
            raise ValueError("minconn cannot exceed maxconn")
        self._dsn = dsn
        self._options = options
        self._maxconn = maxconn
        self._pool: queue.Queue = queue.Queue(maxsize=maxconn)
        self._size_lock = threading.Lock()
        self._created = 0
        self._closed = False
        for _ in range(minconn):
            self._pool.put(self._new_conn())

    def _new_conn(self):
        conn = psycopg2.connect(self._dsn, options=self._options)
        with self._size_lock:
            self._created += 1
        return conn

    def getconn(self):
        if self._closed:
            raise RuntimeError("pool is closed")
        # Fast path — pick up an idle conn.
        try:
            return self._pool.get_nowait()
        except queue.Empty:
            pass
        # Slow path — under cap, mint a new one; at cap, block.
        with self._size_lock:
            can_create = self._created < self._maxconn
            if can_create:
                self._created += 1
        if not can_create:
            return self._pool.get()
        try:
            return psycopg2.connect(self._dsn, options=self._options)
        except Exception:
            with self._size_lock:
                self._created -= 1
            raise

    def putconn(self, conn, *, close: bool = False) -> None:
        broken = close or bool(getattr(conn, "closed", 0))
        if broken:
            try:
                conn.close()
            except Exception:
                pass
            with self._size_lock:
                self._created -= 1
            return
        try:
            self._pool.put_nowait(conn)
        except queue.Full:
            try:
                conn.close()
            except Exception:
                pass
            with self._size_lock:
                self._created -= 1

    def closeall(self) -> None:
        self._closed = True
        while True:
            try:
                conn = self._pool.get_nowait()
            except queue.Empty:
                break
            try:
                conn.close()
            except Exception:
                pass
        with self._size_lock:
            self._created = 0


class DatabaseConnection:
    """Thin wrapper around a gevent-safe connection pool.

    All Postgres access in the codebase flows through this class. Callers grab
    a cursor via the `cursor()` context manager which auto-commits on exit
    and rolls back on exception.
    """

    _instance: Optional["DatabaseConnection"] = None
    _instance_lock = threading.Lock()

    def __init__(self, config: AppConfig) -> None:
        self._config = config.database
        self._pool: Optional[GeventSafePool] = None

    @classmethod
    def get_instance(cls) -> "DatabaseConnection":
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = DatabaseConnection(get_config())
                    cls._instance.connect()
        return cls._instance

    def connect(self) -> None:
        if self._pool is not None:
            return
        log.info(
            "initializing pg pool host=%s port=%s db=%s min=%d max=%d",
            self._config.host, self._config.port, self._config.db,
            self._config.min_pool_size, self._config.max_pool_size,
        )
        self._pool = GeventSafePool(
            minconn=self._config.min_pool_size,
            maxconn=self._config.max_pool_size,
            dsn=self._config.dsn,
            options=f"-c statement_timeout={self._config.statement_timeout_ms}",
        )

    def close(self) -> None:
        if self._pool is not None:
            self._pool.closeall()
            self._pool = None

    @contextmanager
    def cursor(self, dict_rows: bool = True) -> Iterator[psycopg2.extensions.cursor]:
        if self._pool is None:
            self.connect()
        conn = self._pool.getconn()
        broken = False
        try:
            cursor_factory = RealDictCursor if dict_rows else None
            with conn.cursor(cursor_factory=cursor_factory) as cur:
                yield cur
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                # Rollback failed → connection is unusable, don't return it.
                broken = True
            raise
        finally:
            self._pool.putconn(conn, close=broken)

    @contextmanager
    def transaction(self, dict_rows: bool = True) -> Iterator[psycopg2.extensions.cursor]:
        """Same as cursor() but the caller can do multiple ops in one txn.

        Both context managers commit on exit; this exists as an explicit
        marker at the call site that multiple statements share a transaction.
        """
        with self.cursor(dict_rows=dict_rows) as cur:
            yield cur


def get_database() -> DatabaseConnection:
    return DatabaseConnection.get_instance()
