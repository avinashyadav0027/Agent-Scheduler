class Timing:
    """Time-related constants that aren't operational knobs.

    Operational knobs (preloader interval / window, seed delay) live in
    SchedulerConfig and are sourced from env vars. Constants here are
    invariants of the system shape (shard count, batch limits, retries).
    """

    SHARD_COUNT = 16

    PRELOADER_BATCH_LIMIT = 500_000

    DISPATCHER_POLL_INTERVAL_SECONDS = 0.05
    DISPATCHER_POP_LIMIT = 500

    RECONCILER_INTERVAL_SECONDS = 30
    RECONCILER_LOADED_STUCK_THRESHOLD = "30 seconds"
    RECONCILER_ENQUEUED_STUCK_THRESHOLD = "5 minutes"
    RECONCILER_BATCH_LIMIT = 10_000

    CELERY_VISIBILITY_TIMEOUT_SECONDS = 300
    CELERY_TASK_TIME_LIMIT_SECONDS = 120
    CELERY_TASK_SOFT_TIME_LIMIT_SECONDS = 110

    MAX_TASK_RETRIES = 3
