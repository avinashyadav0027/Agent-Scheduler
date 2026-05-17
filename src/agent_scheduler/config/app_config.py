from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class DatabaseConfig(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="PG_", env_file=".env", extra="ignore")

    host: str = Field(default="localhost")
    port: int = Field(default=5432)
    db: str = Field(default="agent_scheduler")
    user: str = Field(default="scheduler")
    password: str = Field(default="scheduler_pwd")
    min_pool_size: int = Field(default=2)
    # Each gevent greenlet that hits the DB borrows a connection. With 2000
    # greenlets per worker the absolute ceiling is the gevent concurrency,
    # but in practice most greenlets are not in the DB call simultaneously.
    # 100 is enough headroom for local dev; in prod put PgBouncer in front
    # and set this back down to ~20.
    max_pool_size: int = Field(default=100)
    statement_timeout_ms: int = Field(default=10_000)

    @property
    def dsn(self) -> str:
        return (
            f"postgresql://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.db}"
        )


class RedisSchedulerConfig(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="REDIS_SCHED_", env_file=".env", extra="ignore")

    host: str = Field(default="localhost")
    port: int = Field(default=6379)
    db: int = Field(default=0)
    # Sized for the worst case of all greenlets hitting Redis at once.
    # redis-py pools by default; this is the upper bound, not the steady state.
    max_connections: int = Field(default=512)
    socket_timeout_seconds: float = Field(default=2.0)


class RedisBrokerConfig(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="REDIS_BROKER_", env_file=".env", extra="ignore")

    host: str = Field(default="localhost")
    port: int = Field(default=6380)
    db: int = Field(default=0)

    @property
    def url(self) -> str:
        return f"redis://{self.host}:{self.port}/{self.db}"


class CeleryConfig(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="CELERY_", env_file=".env", extra="ignore")

    # Greenlets are ~4 KB each; 2000 fits in <10 MB and is well within
    # PgBouncer pool sizing for transaction mode. Bump higher if your
    # downstream connection limits allow.
    worker_concurrency: int = Field(default=2000)
    prefetch_multiplier: int = Field(default=1)


class SchedulerConfig(BaseSettings):
    """Operational knobs for the preloader / seed flow.

    These live in env (not Timing) because they get tweaked while running
    the system locally — e.g. shrink the preloader window for fast feedback.
    """

    model_config = SettingsConfigDict(env_prefix="SCHEDULER_", env_file=".env", extra="ignore")

    # Preloader runs every N seconds.
    preloader_interval_seconds: int = Field(default=60)

    # Preloader fetches PENDING rows whose execution_ts is within this window.
    # Use Postgres interval syntax (e.g. "5 minutes", "1 hour").
    preloader_window: str = Field(default="5 minutes")

    # If an agent is scheduled within this many seconds of `now`, the
    # SchedulerService bypasses the preloader and ZADDs to Redis directly
    # (then flips status to LOADED in PG). Set high (e.g. 3600) for prod,
    # low (e.g. 2) when debugging the preloader path.
    hot_window_seconds: int = Field(default=2)

    # Seed script: agents fire `seed_delay_seconds` from now (with small jitter).
    seed_delay_seconds: int = Field(default=120)


class AppConfig:
    """Aggregate config exposed to the rest of the codebase as a single object."""

    def __init__(self) -> None:
        self.database: DatabaseConfig = DatabaseConfig()
        self.redis_scheduler: RedisSchedulerConfig = RedisSchedulerConfig()
        self.redis_broker: RedisBrokerConfig = RedisBrokerConfig()
        self.celery: CeleryConfig = CeleryConfig()
        self.scheduler: SchedulerConfig = SchedulerConfig()


@lru_cache(maxsize=1)
def get_config() -> AppConfig:
    return AppConfig()
