from __future__ import annotations

import hashlib
from uuid import UUID

from agent_scheduler.constants import Timing


def shard_for(agent_id: UUID) -> int:
    """Deterministic shard for an agent_id. Stable across processes."""
    digest = hashlib.md5(agent_id.bytes).digest()
    return int.from_bytes(digest[:4], "big") % Timing.SHARD_COUNT
