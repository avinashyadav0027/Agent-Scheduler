-- Agent Scheduler — partition maintenance via pg_cron
--
-- Loaded after 001_init_schema.sql (alphabetical order by docker-entrypoint).
-- Requires the Postgres container to be started with:
--     -c shared_preload_libraries=pg_cron
--     -c cron.database_name=agent_scheduler
-- (see docker-compose.yml).

CREATE EXTENSION IF NOT EXISTS pg_cron;

-- ---------------------------------------------------------------------------
-- Daily: drop partitions older than 7 days.
-- Refuses to drop a partition still containing rows with status < COMPLETED
-- unless the caller passes p_force => true (see 001_init_schema.sql).
-- ---------------------------------------------------------------------------
SELECT cron.schedule(
    'drop_old_partitions_daily',
    '0 3 * * *',
    $$SELECT drop_old_partitions(7)$$
);

-- ---------------------------------------------------------------------------
-- Daily: top up the future-partition horizon to 30 days.
-- Idempotent — ensure_partition() uses CREATE TABLE IF NOT EXISTS.
-- Runs after the drop job so the same maintenance window covers both.
-- ---------------------------------------------------------------------------
SELECT cron.schedule(
    'ensure_partitions_ahead_daily',
    '5 3 * * *',
    $$SELECT ensure_partitions_ahead(30)$$
);

-- ---------------------------------------------------------------------------
-- Useful queries for observability (not auto-run, just here as reference):
--
--   -- List scheduled jobs:
--   SELECT jobid, schedule, command, jobname, active FROM cron.job;
--
--   -- Last 20 runs:
--   SELECT jobid, runid, status, return_message, start_time, end_time
--     FROM cron.job_run_details
--    ORDER BY start_time DESC
--    LIMIT 20;
--
--   -- Pause a job:
--   UPDATE cron.job SET active = false WHERE jobname = 'drop_old_partitions_daily';
--
--   -- Reschedule (unschedule + schedule again):
--   SELECT cron.unschedule('drop_old_partitions_daily');
--   SELECT cron.schedule('drop_old_partitions_daily', '0 4 * * *', $$SELECT drop_old_partitions(7)$$);
-- ---------------------------------------------------------------------------
