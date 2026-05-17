"""Celery worker entrypoint — gevent pool, maximum concurrency.

IMPORTANT: monkey.patch_all() MUST run before any other import. Otherwise
modules like `celery`, `redis-py`, `psycopg2` cache references to the
blocking stdlib socket and the patches don't reach them.

Run with:
    python -m agent_scheduler.entrypoints.run_worker

CLI args (if any) are forwarded to celery's worker_main. Defaults are sourced
from CeleryConfig / Timing so a no-arg invocation Just Works:

    -P gevent
    -c <CELERY_WORKER_CONCURRENCY env or 1000>
    -Q <CeleryNames.DEFAULT_QUEUE>
    --prefetch-multiplier=<CELERY_PREFETCH_MULTIPLIER env or 1>
"""
from __future__ import annotations

# ------------------------------------------------------------------ #
# 1. Patch the standard library for gevent. MUST be first.
# ------------------------------------------------------------------ #
from gevent import monkey  # noqa: E402

monkey.patch_all()

# ------------------------------------------------------------------ #
# 2. Patch psycopg2 (C extension — separate path from stdlib patch).
# ------------------------------------------------------------------ #
from psycogreen.gevent import patch_psycopg  # noqa: E402

patch_psycopg()

# ------------------------------------------------------------------ #
# 3. Now safe to import the rest of the codebase.
# ------------------------------------------------------------------ #
import sys  # noqa: E402

from agent_scheduler.celery_app.app import build_celery_app  # noqa: E402
from agent_scheduler.config import get_config  # noqa: E402
from agent_scheduler.constants import CeleryNames  # noqa: E402


def _default_argv() -> list[str]:
    """Default celery worker argv — gevent, max concurrency, single queue."""
    cfg = get_config()
    return [
        "worker",
        "--pool=gevent",
        f"--concurrency={cfg.celery.worker_concurrency}",
        f"--queues={CeleryNames.DEFAULT_QUEUE}",
        f"--prefetch-multiplier={cfg.celery.prefetch_multiplier}",
        "--without-gossip",
        "--without-mingle",
        "--without-heartbeat",
    ]


def main() -> None:
    app = build_celery_app()

    # If the user passed CLI args (beyond the script name), honor them verbatim.
    # Otherwise fall back to our gevent-tuned defaults.
    forwarded = sys.argv[1:]
    argv = forwarded if forwarded else _default_argv()
    app.worker_main(argv=argv)


if __name__ == "__main__":
    main()
