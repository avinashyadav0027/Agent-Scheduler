from enum import IntEnum


class AgentStatus(IntEnum):
    PENDING = 0
    LOADED = 1
    ENQUEUED = 2
    COMPLETED = 3
    FAILED = 4
    CANCELLED = 5
