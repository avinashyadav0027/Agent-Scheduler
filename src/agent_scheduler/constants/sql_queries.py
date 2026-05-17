class SqlQueries:
    """All SQL statements live here. No inline SQL elsewhere."""

    ENSURE_PARTITION = "SELECT ensure_partition(%s::date)"

    INSERT_SCHEDULED_AGENT = """
        INSERT INTO scheduled_agents
            (agent_id, execution_ts, shard, status, payload)
        VALUES
            (%(agent_id)s, %(execution_ts)s, %(shard)s, %(status)s, %(payload)s)
        ON CONFLICT (execution_ts, agent_id) DO NOTHING
    """

    MARK_LOADED = """
        UPDATE scheduled_agents
           SET status = %(loaded_status)s
         WHERE agent_id = %(agent_id)s
           AND execution_ts = %(execution_ts)s
           AND status = %(pending_status)s
    """

    BULK_MARK_LOADED = """
        UPDATE scheduled_agents
           SET status = %(loaded_status)s
         WHERE (execution_ts, agent_id) IN %(items)s
           AND status = %(pending_status)s
    """

    SELECT_PENDING_FOR_SHARD = """
        SELECT agent_id, execution_ts, payload
          FROM scheduled_agents
         WHERE shard = %(shard)s
           AND status = %(pending_status)s
           AND execution_ts <= now() + %(window)s::interval
         ORDER BY execution_ts
         LIMIT %(limit)s
    """

    SELECT_BY_AGENT_ID = """
        SELECT agent_id, execution_ts, shard, status, payload,
               attempts, last_error
          FROM scheduled_agents
         WHERE agent_id = %(agent_id)s
         ORDER BY execution_ts DESC
         LIMIT 1
    """

    MARK_ENQUEUED = """
        UPDATE scheduled_agents
           SET status = %(enqueued_status)s,
               enqueued_at = now()
         WHERE agent_id = %(agent_id)s
           AND execution_ts = %(execution_ts)s
           AND status = %(loaded_status)s
    """

    BULK_MARK_ENQUEUED = """
        UPDATE scheduled_agents
           SET status = %(enqueued_status)s,
               enqueued_at = now()
         WHERE (execution_ts, agent_id) IN %(items)s
           AND status = %(loaded_status)s
    """

    INCREMENT_ATTEMPTS = """
        UPDATE scheduled_agents
           SET attempts = attempts + 1
         WHERE agent_id = %(agent_id)s
           AND execution_ts = %(execution_ts)s
    """

    MARK_COMPLETED = """
        UPDATE scheduled_agents
           SET status = %(completed_status)s,
               completed_at = now()
         WHERE agent_id = %(agent_id)s
           AND execution_ts = %(execution_ts)s
    """

    MARK_FAILED = """
        UPDATE scheduled_agents
           SET status = %(failed_status)s,
               last_error = %(error)s
         WHERE agent_id = %(agent_id)s
           AND execution_ts = %(execution_ts)s
    """

    MARK_CANCELLED = """
        UPDATE scheduled_agents
           SET status = %(cancelled_status)s
         WHERE agent_id = %(agent_id)s
           AND status IN (%(pending_status)s, %(loaded_status)s)
    """

    SELECT_STUCK_LOADED = """
        SELECT agent_id, execution_ts, shard
          FROM scheduled_agents
         WHERE status = %(loaded_status)s
           AND execution_ts < now() - %(threshold)s::interval
         ORDER BY execution_ts
         LIMIT %(limit)s
    """

    SELECT_STUCK_ENQUEUED = """
        SELECT agent_id, execution_ts, shard
          FROM scheduled_agents
         WHERE status = %(enqueued_status)s
           AND enqueued_at < now() - %(threshold)s::interval
         ORDER BY enqueued_at
         LIMIT %(limit)s
    """

