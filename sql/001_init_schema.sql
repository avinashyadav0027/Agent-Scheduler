-- Agent Scheduler — schema bootstrap
-- Auto-loaded by Postgres container on first start (docker-entrypoint-initdb.d).

-- ---------------------------------------------------------------------------
-- Parent partitioned table
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS scheduled_agents (
    agent_id       UUID        NOT NULL,
    execution_ts   TIMESTAMPTZ NOT NULL,
    shard          SMALLINT    NOT NULL,
    status         SMALLINT    NOT NULL DEFAULT 0,
    payload        JSONB,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    enqueued_at    TIMESTAMPTZ,
    completed_at   TIMESTAMPTZ,
    attempts       SMALLINT    NOT NULL DEFAULT 0,
    last_error     TEXT,
    PRIMARY KEY (execution_ts, agent_id)
) PARTITION BY RANGE (execution_ts);

-- ---------------------------------------------------------------------------
-- Function to ensure a partition exists for a given date.
-- The preloader and seed scripts call this to avoid INSERT failures.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION ensure_partition(p_date DATE)
RETURNS VOID
LANGUAGE plpgsql
AS $$
DECLARE
    partition_name TEXT;
    start_date     DATE;
    end_date       DATE;
BEGIN
    start_date     := p_date;
    end_date       := p_date + INTERVAL '1 day';
    partition_name := 'scheduled_agents_' || to_char(p_date, 'YYYY_MM_DD');

    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF scheduled_agents
            FOR VALUES FROM (%L) TO (%L)',
        partition_name, start_date, end_date
    );

    EXECUTE format(
        'CREATE INDEX IF NOT EXISTS %I ON %I (shard, execution_ts) WHERE status = 0',
        partition_name || '_preload_idx', partition_name
    );

    EXECUTE format(
        'CREATE INDEX IF NOT EXISTS %I ON %I (status, execution_ts) WHERE status IN (1, 2)',
        partition_name || '_stuck_idx', partition_name
    );
END;
$$;

-- ---------------------------------------------------------------------------
-- Bulk-create future partitions. Called from cron / app on startup so the
-- pre-created horizon never runs out.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION ensure_partitions_ahead(p_days INT)
RETURNS INT
LANGUAGE plpgsql
AS $$
DECLARE
    d DATE;
    created INT := 0;
BEGIN
    FOR d IN
        SELECT generate_series(
            CURRENT_DATE,
            CURRENT_DATE + (p_days - 1) * INTERVAL '1 day',
            INTERVAL '1 day'
        )::DATE
    LOOP
        PERFORM ensure_partition(d);
        created := created + 1;
    END LOOP;
    RETURN created;
END;
$$;

-- ---------------------------------------------------------------------------
-- Drop partitions older than `p_retention_days`.
--
-- Safety:
--   - Skips partitions whose names don't match the YYYY_MM_DD convention.
--   - Skips partitions still containing rows with status < COMPLETED (0/1/2)
--     unless `p_force = true`. This prevents accidentally losing agents that
--     never finished running.
--
-- Returns: number of partitions dropped.
--
-- Usage (e.g. from cron, once a day):
--     SELECT drop_old_partitions(7);
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION drop_old_partitions(
    p_retention_days INT,
    p_force          BOOLEAN DEFAULT FALSE
)
RETURNS INT
LANGUAGE plpgsql
AS $$
DECLARE
    cutoff_date      DATE;
    partition_record RECORD;
    partition_date   DATE;
    unfinished_count BIGINT;
    dropped_count    INT := 0;
BEGIN
    cutoff_date := CURRENT_DATE - p_retention_days;

    FOR partition_record IN
        SELECT child.relname AS partition_name
          FROM pg_inherits
          JOIN pg_class parent ON pg_inherits.inhparent = parent.oid
          JOIN pg_class child  ON pg_inherits.inhrelid  = child.oid
         WHERE parent.relname = 'scheduled_agents'
         ORDER BY child.relname
    LOOP
        -- Derive YYYY-MM-DD from a name like scheduled_agents_2026_05_17.
        -- Skip anything that doesn't match the convention.
        BEGIN
            partition_date := to_date(
                substring(partition_record.partition_name FROM '\d{4}_\d{2}_\d{2}$'),
                'YYYY_MM_DD'
            );
        EXCEPTION WHEN OTHERS THEN
            CONTINUE;
        END;

        IF partition_date IS NULL OR partition_date >= cutoff_date THEN
            CONTINUE;
        END IF;

        IF NOT p_force THEN
            EXECUTE format(
                'SELECT count(*) FROM %I WHERE status < 3',
                partition_record.partition_name
            )
            INTO unfinished_count;

            IF unfinished_count > 0 THEN
                RAISE NOTICE
                    'drop_old_partitions: skipping % — % unfinished rows (status < 3); use p_force => true to override',
                    partition_record.partition_name, unfinished_count;
                CONTINUE;
            END IF;
        END IF;

        EXECUTE format('DROP TABLE IF EXISTS %I', partition_record.partition_name);
        dropped_count := dropped_count + 1;
        RAISE NOTICE 'drop_old_partitions: dropped %', partition_record.partition_name;
    END LOOP;

    RETURN dropped_count;
END;
$$;

-- ---------------------------------------------------------------------------
-- Initial pre-create: today + 29 days ahead.
-- ---------------------------------------------------------------------------
SELECT ensure_partitions_ahead(30);

-- ---------------------------------------------------------------------------
-- Cross-partition lookup index (admin / cancellation by agent_id).
-- Per-partition lookup is the fast path; this is the fallback.
-- ---------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_agent_lookup
    ON scheduled_agents (agent_id);
