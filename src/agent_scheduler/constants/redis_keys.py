class RedisKeys:
    """Centralized Redis key templates. No string literals scattered in code."""

    SCHED_SHARD_PREFIX = "sched:shard:"
    CLAIMED_SHARD_PREFIX = "sched:claimed:"

    POP_DUE_SCRIPT_SHA_KEY = "agent_scheduler:pop_due_sha"

    @staticmethod
    def shard_key(shard: int) -> str:
        return f"{RedisKeys.SCHED_SHARD_PREFIX}{shard}"

    @staticmethod
    def claimed_key(shard: int) -> str:
        return f"{RedisKeys.CLAIMED_SHARD_PREFIX}{shard}"
