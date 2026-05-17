# Agent Scheduler

A scheduler designed for **100k agents/minute** with execution timing accuracy of ~50ms past `execution_ts`.

Stack: **Postgres** (durable source of truth, daily partitioned) + **Redis** (hot scheduling ZSETs + Celery broker) + **Celery** with **gevent** (worker pool, 2000 concurrency per process).

For visual diagrams of the data flow, status state machine, and component dependencies, see [hld.md](hld.md). The "Database design", "Redis design", and "Celery design" sections below explain each layer in detail.

---

## Quickstart

```bash
# 1. Infra (Postgres + 2× Redis)
docker compose up -d --build

# 2. Python venv + deps
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 3. Env file
cp .env.example .env

# 4. Start every process
./scripts/run_all.sh

# In another terminal (with the same venv activated):
# 5. Seed 100 dummy agents firing ~2 min from now
PYTHONPATH=src python -m agent_scheduler.entrypoints.seed_dummy_data --count 100

# 6. Watch them move through PENDING → LOADED → ENQUEUED → COMPLETED
watch -n 1 "docker exec agent_scheduler_pg psql -U scheduler -d agent_scheduler -tc \
  'SELECT status, count(*) FROM scheduled_agents GROUP BY status ORDER BY status;'"
```

---

## Layout

```
agent_scheduler/
├── docker-compose.yml            Postgres + scheduler Redis + Celery broker Redis
├── docker/postgres/Dockerfile    Postgres 16 + postgresql-16-cron
├── sql/
│   ├── 001_init_schema.sql       Partitioned table + ensure/drop functions
│   └── 002_pg_cron_jobs.sql      Daily partition maintenance via pg_cron
├── lua/
│   └── pop_due.lua               Atomic ZRANGEBYSCORE + ZREM + claim
├── scripts/
│   └── run_all.sh                Boot preloader + dispatchers + reconciler + worker
├── requirements.txt
├── pyproject.toml
├── .env.example                  All env vars with sensible defaults
└── src/agent_scheduler/
    ├── constants/                Status enum, Redis keys, SQL queries, timing
    ├── config/                   pydantic BaseSettings — env-driven
    ├── db/                       DatabaseConnection (gevent-safe pool)
    ├── dao/                      ScheduledAgentDao — all SQL goes through it
    ├── redis_client/             RedisConnection + SchedulerCache (ZSET ops)
    ├── services/                 Scheduler / Preloader / Dispatcher / Reconciler
    ├── celery_app/               Celery app + run_agent task
    └── entrypoints/              Process-launcher scripts
```

---

## Environment variables

All settings have safe defaults — you don't need to set anything for local dev (just `cp .env.example .env`). Override any value by exporting it or editing `.env`.

### Postgres (`PG_*`)

| Var | Default | Purpose |
|---|---|---|
| `PG_HOST` | `localhost` | Host where Postgres listens |
| `PG_PORT` | `5432` | Port |
| `PG_DB` | `agent_scheduler` | Database name |
| `PG_USER` | `scheduler` | Username |
| `PG_PASSWORD` | `scheduler_pwd` | Password |
| `PG_MIN_POOL_SIZE` | `2` | Idle connections kept warm in the pool |
| `PG_MAX_POOL_SIZE` | `100` | Hard cap on connections per process (use PgBouncer in prod) |
| `PG_STATEMENT_TIMEOUT_MS` | `10000` | Server-side query timeout |

### Redis — scheduling layer (`REDIS_SCHED_*`)

| Var | Default | Purpose |
|---|---|---|
| `REDIS_SCHED_HOST` | `localhost` | Host where the **scheduler** Redis lives |
| `REDIS_SCHED_PORT` | `6379` | Port |
| `REDIS_SCHED_DB` | `0` | DB index |
| `REDIS_SCHED_MAX_CONNECTIONS` | `512` | Pool max (sized for 2000 greenlets) |
| `REDIS_SCHED_SOCKET_TIMEOUT_SECONDS` | `2.0` | Per-op socket timeout |

### Redis — Celery broker (`REDIS_BROKER_*`)

| Var | Default | Purpose |
|---|---|---|
| `REDIS_BROKER_HOST` | `localhost` | Host where the **broker** Redis lives (separate from scheduler Redis!) |
| `REDIS_BROKER_PORT` | `6380` | Port |
| `REDIS_BROKER_DB` | `0` | DB index |

### Celery (`CELERY_*`)

| Var | Default | Purpose |
|---|---|---|
| `CELERY_WORKER_CONCURRENCY` | `2000` | Greenlets per worker process |
| `CELERY_PREFETCH_MULTIPLIER` | `1` | Tasks held in-flight per concurrency slot; keep at 1 for fair distribution |

### Scheduler operational knobs (`SCHEDULER_*`)

These are the ones you'll tweak most for testing.

| Var | Default | Purpose |
|---|---|---|
| `SCHEDULER_PRELOADER_INTERVAL_SECONDS` | `60` | How often the preloader fires (seconds) |
| `SCHEDULER_PRELOADER_WINDOW` | `5 minutes` | How far ahead the preloader fetches (Postgres interval syntax) |
| `SCHEDULER_HOT_WINDOW_SECONDS` | `2` | If agent fires within this many seconds, skip the preloader and ZADD straight to Redis from the API. Set high (`3600`) in prod; low (`2`) when debugging the preloader path |
| `SCHEDULER_SEED_DELAY_SECONDS` | `120` | Default `--delay-seconds` value for the seed script |

### Misc

| Var | Default | Purpose |
|---|---|---|
| `LOG_LEVEL` | `INFO` | Python root logger level |

### `run_all.sh` script knobs

These are shell env vars, not loaded from `.env`:

| Var | Default | Purpose |
|---|---|---|
| `SHARD_COUNT` | `16` | Number of dispatcher processes (must match `Timing.SHARD_COUNT`) |
| `LOG_DIR` | `./logs` | Where each process's log file is written |
| `PYTHON` | `python3` | Python interpreter to use (set to `.venv/bin/python` if not activating venv) |
| `SKIP_INFRA_WAIT` | `0` | Set to `1` to skip the docker-container readiness probes |

---

## Run the system

### Easy mode — one command starts everything

```bash
./scripts/run_all.sh
```

Boots the worker, reconciler, 16 dispatchers, and the preloader. Waits for the
Docker containers to be healthy first, appends logs to `./logs/<name>.log`
(with a session-start header so you can tell sessions apart), and tails them
all in the foreground. Ctrl-C does a clean SIGTERM → SIGKILL shutdown of every
process.

### Manual mode — start each component yourself

Useful for poking at one component in isolation. Each component has its own entrypoint.

#### Preloader (PG → Redis)

```bash
PYTHONPATH=src python -m agent_scheduler.entrypoints.run_preloader
```

Runs forever. Polls every `SCHEDULER_PRELOADER_INTERVAL_SECONDS`, loads agents whose `execution_ts` is within `SCHEDULER_PRELOADER_WINDOW`.

#### Dispatchers (Redis → Celery, one process per shard)

```bash
# One per shard (0..15)
for s in $(seq 0 15); do
  PYTHONPATH=src python -m agent_scheduler.entrypoints.run_dispatcher --shard $s &
done
```

Each polls its assigned Redis ZSET every 50ms and hands due items to Celery.

#### Reconciler (PG safety net)

```bash
PYTHONPATH=src python -m agent_scheduler.entrypoints.run_reconciler
```

Every 30s: re-ZADDs rows stuck at `LOADED`, re-enqueues rows stuck at `ENQUEUED`.

#### Celery workers (gevent, executes agents)

**Always launch via the Python entrypoint, never `celery -A ...` directly.**
The entrypoint monkey-patches gevent + psycopg2 at the top of the file —
before any other import — so the patches take effect for every module:

```bash
PYTHONPATH=src python -m agent_scheduler.entrypoints.run_worker
```

With no args it uses gevent-tuned defaults:
- `--pool=gevent`
- `--concurrency=2000` (from `CELERY_WORKER_CONCURRENCY` env)
- `--queues=agents`
- `--prefetch-multiplier=1`
- `--without-gossip --without-mingle --without-heartbeat`

Override any flag by passing it on the command line:

```bash
PYTHONPATH=src python -m agent_scheduler.entrypoints.run_worker worker -P gevent -c 4000 -Q agents
```

> ⚠ Do **not** run `celery -A agent_scheduler.celery_app.app worker -P gevent` directly.
> Even though Celery handles the basic `monkey.patch_all()` itself when you use
> `-P gevent`, psycopg2 (a C extension) needs a separate `psycogreen` patch that
> Celery does *not* apply. Without it, every DB call inside the agent task
> blocks the entire greenlet pool — i.e. 2000 concurrency collapses to ~1.

---

## Seed dummy agents

```bash
# Default — 50 agents firing ~2 min from now (± 5s jitter)
PYTHONPATH=src python -m agent_scheduler.entrypoints.seed_dummy_data

# 100 agents firing 60s from now
PYTHONPATH=src python -m agent_scheduler.entrypoints.seed_dummy_data --count 100 --delay-seconds 60

# 500 agents firing 5 min from now, spread over ±30s
PYTHONPATH=src python -m agent_scheduler.entrypoints.seed_dummy_data --count 500 --delay-seconds 300 --jitter-seconds 30
```

| Flag | Default | Purpose |
|---|---|---|
| `--count` | `50` | How many agents to create |
| `--delay-seconds` | `SCHEDULER_SEED_DELAY_SECONDS` (`120`) | All agents fire at `now + this` |
| `--jitter-seconds` | `5.0` | ± random offset around the target time |

### Choosing the delay to exercise different paths

| Goal | Use |
|---|---|
| Test the **hot path** (API → Redis direct) | `--delay-seconds 1` while `SCHEDULER_HOT_WINDOW_SECONDS=2` |
| Test the **preloader path** | `--delay-seconds 120` while `SCHEDULER_HOT_WINDOW_SECONDS=2` |
| Test **long-future** scheduling | `--delay-seconds 7200` (2h) — only preloader picks it up when the time comes |

---

## Verify it's working

```bash
# Status distribution in PG
docker exec agent_scheduler_pg psql -U scheduler -d agent_scheduler -c \
  "SELECT status, count(*) FROM scheduled_agents GROUP BY status ORDER BY status;"

# Redis ZSETs per shard
for s in $(seq 0 15); do
  echo -n "shard $s: "
  docker exec agent_scheduler_redis_scheduler redis-cli ZCARD "sched:shard:$s"
done

# Celery broker queue depth
docker exec agent_scheduler_redis_broker redis-cli LLEN agents

# Dispatch lag analysis (avg/max seconds past execution_ts before completion)
docker exec agent_scheduler_pg psql -U scheduler -d agent_scheduler -c "
SELECT
  to_char(date_trunc('minute', completed_at), 'YYYY-MM-DD HH24:MI') AS minute,
  count(*) AS n,
  avg(extract(epoch from (completed_at - execution_ts))) AS avg_lag_s,
  max(extract(epoch from (completed_at - execution_ts))) AS max_lag_s
FROM scheduled_agents
WHERE completed_at IS NOT NULL
GROUP BY 1 ORDER BY 1 DESC LIMIT 10;
"
```

### Expected progression after `--count 100 --delay-seconds 120`

```
T+0s     → 100 rows at PENDING (status=0)
T+60s    → preloader cycle: all 100 move to LOADED (status=1), ZADDed to Redis
T+120s   → execution_ts arrives, dispatchers pop, broker receives, workers run
T+~121s  → all 100 at COMPLETED (status=3), Redis empty, broker empty
```

---

## Partition maintenance (pg_cron, automatic)

pg_cron runs two jobs daily inside Postgres — no external cron / k8s CronJob needed:

| Job | Schedule (UTC) | What it does |
|---|---|---|
| `drop_old_partitions_daily` | `0 3 * * *` | Drops partitions older than 7 days (skips any with `status < 3` rows unless forced) |
| `ensure_partitions_ahead_daily` | `5 3 * * *` | Tops up future partition horizon to 30 days |

Inspect status:
```bash
docker exec agent_scheduler_pg psql -U scheduler -d agent_scheduler -c \
  "SELECT jobname, schedule, active FROM cron.job;"

docker exec agent_scheduler_pg psql -U scheduler -d agent_scheduler -c \
  "SELECT jobname, status, return_message, start_time, end_time
     FROM cron.job_run_details JOIN cron.job USING (jobid)
     ORDER BY start_time DESC LIMIT 20;"
```

Manual run (e.g. to test):
```bash
docker exec agent_scheduler_pg psql -U scheduler -d agent_scheduler -c \
  "SELECT drop_old_partitions(7); SELECT ensure_partitions_ahead(30);"
```

---

## Status lifecycle (`AgentStatus`)

| Value | Name | Meaning |
|---|---|---|
| 0 | `PENDING`   | Inserted into PG; not yet in Redis |
| 1 | `LOADED`    | In Redis ZSET, waiting for dispatcher |
| 2 | `ENQUEUED`  | Handed to Celery broker |
| 3 | `COMPLETED` | Worker finished successfully |
| 4 | `FAILED`    | Exhausted retries |
| 5 | `CANCELLED` | Cancelled before execution |

---

## Topology

```
schedule API ──INSERT──► Postgres ──(every 60s)──► Preloader ──ZADD──► Redis ZSET
                                                                       (16 shards)
                                                                          │
                                                                          ▼ poll 50ms
                                                                       Dispatcher ──apply_async──► Celery broker
                                                                                                      │
                                                                                                      ▼
                                                                                                  Celery worker
                                                                                                  (gevent, c=2000)
                                                                                                      │
                                                                                                      ▼
                                                                                                  PG status=3
```

If the agent fires within `SCHEDULER_HOT_WINDOW_SECONDS`, the API path bypasses the preloader and ZADDs to Redis directly.

---

## Database design

Postgres is the **durable source of truth**. Every scheduled agent lives here; Redis is only a derived hot index in front of it.

### Schema

```sql
CREATE TABLE scheduled_agents (
    agent_id      UUID        NOT NULL,
    execution_ts  TIMESTAMPTZ NOT NULL,
    shard         SMALLINT    NOT NULL,         -- hash(agent_id) % 16
    status        SMALLINT    NOT NULL DEFAULT 0,
    payload       JSONB,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    enqueued_at   TIMESTAMPTZ,
    completed_at  TIMESTAMPTZ,
    attempts      SMALLINT    NOT NULL DEFAULT 0,
    last_error    TEXT,
    PRIMARY KEY (execution_ts, agent_id)        -- partition key must be in PK
) PARTITION BY RANGE (execution_ts);
```

### Partitioning — daily, dropped after 7 days

Each day gets its own partition (`scheduled_agents_2026_05_17`). At 100k/min sustained that's ~144M rows / ~34 GB per partition. Cleanup is `DROP TABLE`, not `DELETE` — instant, no vacuum needed. Pre-create function (`ensure_partitions_ahead(30)`) keeps a 30-day future horizon. `drop_old_partitions(7)` removes anything older than 7 days *and* refuses to drop partitions with non-terminal rows (`status < 3`) unless forced. Both run daily inside Postgres via **pg_cron** — no external scheduler needed.

If sustained throughput pushes daily partitions much past 50 GB, switch to hourly partitions (~1.4 GB each) — same code, just `p_interval => '1 hour'`.

### Indexes — partial, by status

```sql
-- Preloader's hot query: O(small) thanks to the partial index
CREATE INDEX idx_preload ON scheduled_agents (shard, execution_ts) WHERE status = 0;

-- Reconciler scan: also tiny
CREATE INDEX idx_stuck   ON scheduled_agents (status, execution_ts) WHERE status IN (1, 2);

-- Cross-partition lookup (admin / cancellation)
CREATE INDEX idx_agent_lookup ON scheduled_agents (agent_id);
```

Partial indexes shrink the working set ~100× — completed rows (~99% of the table) are unindexed and just sit until partition drop.

### Cross-system atomicity (Redis ↔ PG)

There's no real ACID transaction across two systems. The pattern in [SchedulerService](src/agent_scheduler/services/scheduler_service.py) and the preloader is:

1. **ZADD first, UPDATE PG second.**
2. **Both ops are idempotent** — ZADD with same member updates the score, UPDATE has `AND status = 0` guard.
3. **Reconciler is the safety net** for partial failures.

| Failure | Recovery |
|---|---|
| ZADD ok, UPDATE fails | Next preloader cycle re-ZADDs (no-op) and retries UPDATE. Safe. |
| Crash between ZADD and UPDATE | Same as above. Safe. |
| Worker died mid-task | Celery `acks_late` re-delivers; idempotency guard makes duplicate a no-op. |
| Worker done but PG update lost | Reconciler sees `status=2` stuck > 5min, re-enqueues. Idempotency guard catches duplicate. |

### Why Postgres over alternatives

| Feature this design needs | Postgres | MySQL | Cassandra | DynamoDB | Mongo |
|---|---|---|---|---|---|
| Range partitioning + auto-drop | ✅ | ⚠️ clunky | ❌ TTL only | ✅ TTL | ⚠️ sharding |
| Partial indexes | ✅ | ❌ | ❌ | ❌ | ✅ |
| Advisory locks | ✅ | ⚠️ quirky | ❌ | ❌ | ❌ |
| MVCC for read/write concurrency | ✅ | ✅ | ❌ | ❌ | ✅ |
| `SKIP LOCKED` work-queue primitive | ✅ | ✅ (8.0+) | ❌ | ❌ | ❌ |
| Ad-hoc SQL for admin queries | ✅ | ✅ | ❌ | ❌ | ❌ |

At single-region 100k/min, plain Postgres is the boring correct answer. Move off only at >10M/min sustained (Cassandra / DynamoDB), multi-region active-active (CockroachDB / Spanner), or pay-per-use cost preference (DynamoDB).

### Sharding — why 16

Same shard count (`hash(agent_id) % 16`) flows through PG column, Redis ZSET keys, and dispatcher process count. The number is derived, not magic:

```
shards ≈ 2^ceil(log2(total_throughput / target_per_shard_rate))
       ≈ 2^ceil(log2(1667 / 100)) = 16
```

Five constraints push toward 16: per-shard rate stays comfortably low (~100/sec), failure blast radius is ~6% of traffic on dispatcher crash, hot-tenant spikes are absorbed, ops complexity is manageable on 1–2 boxes, and there's ~16× scale headroom before re-sharding (one Redis Cluster node per shard).

---

## Redis design

Two **separate** Redis instances — don't mix them:

| Instance | Purpose | Persistence |
|---|---|---|
| `redis-scheduler` (`:6379`) | Time-ordered ZSETs, Lua scripts | AOF every 1s, `noeviction` |
| `redis-broker` (`:6380`) | Celery's FIFO task queue | Ephemeral (it's just a transport) |

Why separate: a preloader burst on the scheduler must not slow Celery's `BRPOP`, and Celery worker fan-out must not delay dispatcher Lua latency.

### Keys

```
sched:shard:0     ZSET   member=agent_id, score=execution_ts_ms
sched:shard:1     ZSET   …
...
sched:shard:15    ZSET   …

sched:claimed:0   ZSET   member=agent_id, score=claimed_at_ms
sched:claimed:1   ZSET   …
...
sched:claimed:15  ZSET   …
```

- **16 main shards** — dispatchers own one each.
- **16 claimed shards** — parking lot for popped-but-not-yet-`apply_async`'d items. Recovers items lost in dispatcher crashes.

That's all. No payloads, no status history, no derived state.

### The Lua pop script (atomic)

[lua/pop_due.lua](lua/pop_due.lua) does `ZRANGEBYSCORE + ZREM + ZADD into claimed` in one server-side operation. Loaded once via `SCRIPT LOAD`, invoked via `EVALSHA` every 50ms per shard.

```lua
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, limit)
if #due > 0 then
  redis.call('ZREM', KEYS[1], unpack(due))
  redis.call('ZADD', KEYS[2], ...)        -- park in claimed
end
return due
```

No two dispatchers can race for the same item; no item is lost if the dispatcher dies after popping.

### Why we shard (Redis is single-threaded — why does it matter?)

Sharding does NOT add Redis-internal parallelism. It still matters because:

1. **Bounded blast radius for slow ops.** A Lua call blocks every other Redis client while it runs. Smaller per-shard ZSET → faster Lua → less head-of-line blocking for API writes.
2. **Parallel dispatcher processes.** One per shard. Crashes are isolated, scaling is "add more shards = add more dispatcher processes."
3. **Preloader writes don't stall the system.** Staggered per-shard ZADDs.
4. **Scale-out is free.** Today: 16 shards on one Redis. Tomorrow: split across a Redis Cluster of up to 16 nodes without re-sharding.

### Memory sizing

ZSET entry overhead: ~80 bytes per `(agent_id, score)` pair.

| Hot window | Total entries (100k/min) | RAM |
|---|---|---|
| 5 min  | 500k  | ~40 MB  |
| 15 min | 1.5M  | ~120 MB |
| 1 hour | 6M    | ~480 MB |
| 2 hours | 12M  | ~960 MB |

A single `cache.m6g.large` (~6 GB usable) handles everything up to 2 hours of hot window with headroom. No clustering needed at this scale.

### Op rates at 100k/min

| Path | Op | Rate | Batched? |
|---|---|---|---|
| Schedule API hot-path | ZADD | ~1.7k/sec | No (per-request) |
| Preloader | ZADD | bursts | Yes (pipelined) |
| Dispatcher pop | Lua | 320/sec (16 × 20Hz) | Yes (atomic in Lua) |
| Dispatcher ack | ZREM | ~1.7k/sec | No (per-task) |

Total ~5k ops/sec — Redis sits at <5% CPU.

---

## Celery design

Celery is the **execution layer only**. It does not handle "fire at timestamp T" — that's the upstream Postgres + Redis scheduler's job. Celery's job is: "this task is due *now*, execute it on a worker with at-least-once delivery."

### Why not Celery's built-in `eta` / `countdown`

`apply_async(eta=...)` looks tempting but at 100k/min it breaks:
- The broker is FIFO, not time-indexed. A worker pulls the task **immediately**, sees the eta in the future, and **holds it in worker memory** until the eta arrives.
- Worker RAM balloons holding 100k+ pending tasks.
- Worker restart / deploy → all pending tasks **lost** (they're in RAM, not the broker).
- `prefetch_multiplier=4` (default) makes one worker hoard future tasks while others idle.
- No efficient cancellation.

That's why the Redis ZSET layer exists — to keep time-ordering *out* of Celery. Celery sees only tasks due **now**.

### Worker config — gevent, c=2000, prefetch=1

```bash
PYTHONPATH=src python -m agent_scheduler.entrypoints.run_worker
# expands to:
#   celery -A agent_scheduler.celery_app.app worker
#       --pool=gevent
#       --concurrency=2000
#       --queues=agents
#       --prefetch-multiplier=1
#       --without-gossip --without-mingle --without-heartbeat
```

Agents are I/O-bound (LLM / HTTP / DB), so gevent's user-space "threads" win: 2000 greenlets per process at ~10 MB RAM. Prefork would need 2000 processes for the same parallelism.

### Monkey-patching — non-negotiable for gevent + psycopg2

Gevent gives cheap concurrency by running many greenlets in one OS thread. This only works if I/O calls **cooperate** (yield) instead of blocking the thread. The stdlib doesn't cooperate by default — `monkey.patch_all()` swaps blocking socket/time/threading primitives for gevent-aware versions.

**The patches must run BEFORE any other import** — otherwise modules cache references to the blocking versions. [run_worker.py](src/agent_scheduler/entrypoints/run_worker.py):

```python
# MUST be the absolute first lines of the worker entrypoint
from gevent import monkey; monkey.patch_all()
from psycogreen.gevent import patch_psycopg; patch_psycopg()

# Only NOW safe to import anything else
import sys
from agent_scheduler.celery_app.app import build_celery_app
```

psycopg2 needs the extra `psycogreen` patch because it's a C extension — it bypasses Python's `socket` module and calls libc directly, which `monkey.patch_all()` can't touch.

⚠ **Do not run `celery -A ... worker -P gevent` directly.** Celery handles the basic `monkey.patch_all()` itself, but does NOT apply `psycogreen`. Without it, every DB call inside the agent task blocks the entire greenlet pool — i.e. 2000 concurrency collapses to ~1.

### Delivery guarantees — `acks_late=True`

| Mode | Behavior on worker crash mid-task |
|---|---|
| `acks_early` (default) | Task **lost** — already acked before execution |
| **`acks_late=True`** | Broker re-delivers after `visibility_timeout` — at-least-once |

Combined with idempotent task code, this gives reliable delivery. Worker crash → broker re-delivers → idempotency guard makes re-run a no-op or safe redo.

### Task code — idempotent by design

```python
@app.task(name="agents.run_agent", ...)
def run_agent(self, agent_id_str: str) -> None:
    row = dao.fetch_by_agent_id(agent_id)

    # IDEMPOTENCY GUARD — at-least-once means duplicates are possible
    if row.status == AgentStatus.COMPLETED: return
    if row.status == AgentStatus.CANCELLED: return

    try:
        _execute_agent_logic(agent_id, row.payload)
    except TransientError:
        raise                          # autoretry catches
    except Exception as e:
        dao.mark_failed(...)
        return

    dao.mark_completed(...)
```

Design rules:
- **`agent_id` is the ONLY argument.** Payload lives in PG. Broker messages stay tiny.
- **Status of truth is PG, not Celery's ack.** Celery's ack means "task popped safely off the broker", not "agent executed successfully."
- **`time_limit` / `soft_time_limit` are non-optional** — a single hung agent permanently consumes a greenlet.

### No result backend

`backend=None` is deliberate. Storing return values would add ~1.7k extra writes/sec. We track status in PG (`scheduled_agents.status`, `last_error`, `completed_at`) — that's where observability queries should go.

---

## Stopping

In the `run_all.sh` terminal: Ctrl-C — sends SIGTERM to all 19 processes, waits up to 5s, then SIGKILL.

To wipe state for a clean slate:

```bash
docker compose down -v       # drop containers AND volumes (PG data + Redis state)
rm -rf logs/                  # nuke logs
```
