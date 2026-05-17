# Agent Scheduler — High-Level Design

Companion to the "Database design", "Redis design", and "Celery design" sections in [README.md](README.md). This document is the visual map of how everything fits together.

---

## 1. System context

```mermaid
flowchart LR
    caller([Caller<br/>app / cron / api])
    sched[(Scheduler<br/>service)]
    workers([Agent runtime<br/>LLM / HTTP / DB])

    caller -- schedule(agent_id, ts, payload) --> sched
    caller -- cancel(agent_id) --> sched
    sched -- runs at execution_ts --> workers
```

A caller hands the scheduler a `(execution_ts, payload)` tuple. The scheduler is responsible for invoking the agent runtime at (or within 50ms of) `execution_ts`.

---

## 2. Data-flow / runtime topology

```mermaid
flowchart TB
    subgraph CALLER[Application code]
        api[SchedulerService.schedule]
    end

    subgraph PG[Postgres — source of truth]
        table[(scheduled_agents<br/>partitioned by day)]
    end

    subgraph REDIS_S[Redis-scheduler — hot index]
        z0((sched:shard:0..15<br/>ZSETs))
        c0((sched:claimed:0..15<br/>ZSETs))
    end

    subgraph PROC[Long-running processes]
        pre[PreloaderService<br/>every SCHEDULER_PRELOADER_INTERVAL_SECONDS<br/>default 60s]
        disp[DispatcherService<br/>1 per shard, poll 50ms]
        rec[ReconcilerService<br/>every 30s]
    end

    subgraph BROKER[Redis-broker]
        q[[Celery queue<br/>agents]]
    end

    subgraph CELERY[Celery worker pool]
        w[run_agent task<br/>gevent c=2000]
    end

    api -- 1. INSERT status=0 --> table
    api -- 2. ZADD if in hot window --> z0
    api -- 3. UPDATE status=1 --> table

    pre -- SELECT pending<br/>WHERE next SCHEDULER_PRELOADER_WINDOW<br/>default 5 minutes --> table
    pre -- ZADD bulk --> z0
    pre -- UPDATE status=1 --> table

    disp -- pop_due Lua --> z0
    disp -- park in claimed --> c0
    disp -- apply_async --> q
    disp -- ZREM from claimed --> c0

    q -- BRPOP --> w
    w -- SELECT row --> table
    w -- UPDATE status=3 --> table

    rec -- SELECT status=1 stuck --> table
    rec -- re-ZADD --> z0
    rec -- SELECT status=2 stuck --> table
    rec -- re-apply_async --> q
```

### What flows where

| Edge | Carries | Frequency |
|---|---|---|
| `api → PG` | INSERT (status=0) | Per schedule() call |
| `api → Redis` | ZADD for hot-window items | Per schedule() in hot window |
| `Preloader → PG` | SELECT pending within `SCHEDULER_PRELOADER_WINDOW` (default 5 min) | Every `SCHEDULER_PRELOADER_INTERVAL_SECONDS` (default 60s) × 16 shards |
| `Preloader → Redis` | bulk pipelined ZADD | Every `SCHEDULER_PRELOADER_INTERVAL_SECONDS` × 16 shards |
| `Dispatcher → Redis` | Lua pop_due | Every 50ms × 16 shards |
| `Dispatcher → Broker` | apply_async | Per due agent (1.7k/s at 100k/min) |
| `Worker → PG` | SELECT payload + UPDATE status | Per task execution |
| `Reconciler → PG/Redis/Broker` | recovery writes | Every 30s, only when something stuck |

---

## 3. Code / module architecture

```mermaid
flowchart TB
    subgraph ENTRY[entrypoints/]
        ep1[run_preloader.py]
        ep2[run_dispatcher.py]
        ep3[run_reconciler.py]
        ep4[run_worker.py]
        ep5[seed_dummy_data.py]
    end

    subgraph SERVICES[services/]
        ss[SchedulerService]
        ps[PreloaderService]
        ds[DispatcherService]
        rs[ReconcilerService]
        sh[sharding.shard_for]
    end

    subgraph CELERY_PKG[celery_app/]
        cap[app.py<br/>Celery instance]
        ctsk[tasks.py<br/>run_agent + enqueue_agent]
    end

    subgraph DAO_PKG[dao/]
        bdao[BaseDao]
        sad[ScheduledAgentDao]
    end

    subgraph REDIS_PKG[redis_client/]
        rconn[RedisConnection]
        sc[SchedulerCache<br/>+ pop_due.lua]
    end

    subgraph DB_PKG[db/]
        dbconn[DatabaseConnection]
    end

    subgraph CFG[config/]
        ac[AppConfig<br/>pydantic BaseSettings]
    end

    subgraph CONST[constants/]
        st[AgentStatus]
        rk[RedisKeys]
        sq[SqlQueries]
        tm[Timing]
        cn[CeleryNames]
    end

    ep1 --> ps
    ep2 --> ds
    ep3 --> rs
    ep5 --> ss

    ss --> sad
    ss --> sc
    ss --> sh
    ps --> sad
    ps --> sc
    ds --> sc
    ds --> ctsk
    rs --> sad
    rs --> sc
    rs --> ctsk

    ctsk --> sad
    cap --> ac

    sad --> bdao
    sad --> sq
    sad --> st
    bdao --> dbconn

    sc --> rconn
    sc --> rk

    dbconn --> ac
    rconn --> ac

    ss -.uses.-> tm
    ps -.uses.-> tm
    ds -.uses.-> tm
    rs -.uses.-> tm
    cap -.uses.-> cn
    cap -.uses.-> tm
    ctsk -.uses.-> cn
```

### Layer rules

- **Constants** have zero deps — pure data, no I/O.
- **Config** depends only on env vars; everything reads from `get_config()`.
- **`db/`** and **`redis_client/connection.py`** own their respective connection pools. Nothing else opens raw connections.
- **DAO** is the only thing that runs SQL. Services call DAO methods, never raw SQL.
- **`SchedulerCache`** is the only thing that touches ZSETs / Lua.
- **Services** orchestrate DAO + cache + Celery dispatch.
- **Entrypoints** are thin: wire dependencies, call `service.run_forever()`.

---

## 4. Status state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: SchedulerService.schedule()<br/>INSERT
    PENDING --> LOADED: Preloader ZADD<br/>or hot-window ZADD
    LOADED --> ENQUEUED: Dispatcher apply_async
    ENQUEUED --> COMPLETED: Worker success
    ENQUEUED --> FAILED: Retries exhausted

    PENDING --> CANCELLED: SchedulerService.cancel()
    LOADED --> CANCELLED: SchedulerService.cancel()<br/>(+ Redis ZREM)

    LOADED --> LOADED: Reconciler re-ZADD<br/>(stuck > 30s)
    ENQUEUED --> ENQUEUED: Reconciler re-apply_async<br/>(stuck > 5min)

    COMPLETED --> [*]: partition dropped after 7d
    FAILED --> [*]
    CANCELLED --> [*]
```

| Status | Int | Set by | Recoverable? |
|---|---|---|---|
| `PENDING` | 0 | INSERT | yes — preloader picks up |
| `LOADED` | 1 | Preloader / hot-window | yes — reconciler re-ZADDs |
| `ENQUEUED` | 2 | Dispatcher | yes — reconciler re-enqueues |
| `COMPLETED` | 3 | Worker success | terminal |
| `FAILED` | 4 | Worker exhausted retries | terminal |
| `CANCELLED` | 5 | Cancel API | terminal |

---

## 5. Failure-recovery paths

Every step in the happy path has a corresponding recovery story. Postgres is the eventual source of truth.

```mermaid
flowchart TB
    classDef ok fill:#d4f4dd,stroke:#2a8a3f
    classDef bad fill:#fde0e0,stroke:#b33
    classDef rec fill:#fff5cc,stroke:#b39200

    s1[ZADD ok / UPDATE fails]:::bad
    s2[ZADD fails entirely]:::bad
    s3[Dispatcher crash<br/>after ZREM, before apply_async]:::bad
    s4[Worker crash mid-task]:::bad
    s5[Worker succeeded<br/>but PG UPDATE failed]:::bad
    s6[Redis dies entirely]:::bad

    r1[Next preloader re-ZADDs<br/>idempotent, retries UPDATE]:::rec
    r2[Row stays status=0<br/>next preloader picks up]:::rec
    r3[Janitor sees claimed item<br/>older than 30s, re-enqueues]:::rec
    r4[acks_late + visibility_timeout<br/>broker re-delivers]:::rec
    r5[Reconciler sees status=2<br/>old, re-enqueues, idempotency guard no-ops]:::rec
    r6[Sentinel failover + preloader<br/>replays from PG]:::rec

    s1 --> r1
    s2 --> r2
    s3 --> r3
    s4 --> r4
    s5 --> r5
    s6 --> r6
```

The two invariants that make this work:

1. **Every Redis op is idempotent** — ZADD on existing member just updates the score.
2. **Every PG update has a status-guard** — `WHERE status = X` prevents regressing rows that have already moved on.

---

## 6. Sharding model

```
agent_id (UUID)
   │
   │  shard_for() = int.from_bytes(md5(agent_id)[:4], 'big') % 16
   ▼
┌──────────────────────────────────────────────────────────────┐
│  shard 0    shard 1    shard 2    ...    shard 14   shard 15 │
├──────────────────────────────────────────────────────────────┤
│  PG row     PG row     PG row     ...    PG row     PG row   │
│  (shard col stored)                                          │
├──────────────────────────────────────────────────────────────┤
│  Redis      Redis      Redis      ...    Redis      Redis    │
│  ZSET 0     ZSET 1     ZSET 2            ZSET 14    ZSET 15  │
├──────────────────────────────────────────────────────────────┤
│  Dispatcher Dispatcher Dispatcher ...    Dispatcher Dispatcher │
│  process    process    process           process    process   │
└──────────────────────────────────────────────────────────────┘
```

`shard` is **fixed at insert time** (stored in the PG row) so routing is stable across processes. The same shard count (16) is used at every layer: PG column, Redis ZSET key, dispatcher process count.

See the "Sharding — why 16" subsection in [README.md](README.md) for the derivation.

---

## 7. Infrastructure topology

```mermaid
flowchart LR
    subgraph HOST[docker compose]
        pg[postgres:16<br/>:5432<br/>pg_data volume]
        rs[redis:7 scheduler<br/>:6379<br/>AOF every 1s]
        rb[redis:7 broker<br/>:6380<br/>ephemeral]
    end

    subgraph APP[Application processes]
        api[Schedule API<br/>app process]
        pre[Preloader<br/>1 process]
        d1[Dispatcher × 16<br/>one per shard]
        recp[Reconciler<br/>1 process]
        cw[Celery workers<br/>gevent c=2000]
    end

    api --> pg
    api --> rs
    pre --> pg
    pre --> rs
    d1 --> rs
    d1 --> rb
    recp --> pg
    recp --> rs
    recp --> rb
    cw --> pg
    cw --> rb
```

**Deployment shape** for 100k/min (with c=2000 gevent per worker, ~2s avg agent runtime → 3.4k concurrent needed):
- 1 Postgres primary (+ sync replica in prod)
- 1 Redis-scheduler (+ Sentinel replica in prod)
- 1 Redis-broker
- 1 preloader process (any box)
- 16 dispatcher processes (1–2 boxes)
- 1 reconciler process (any box)
- 3–4 Celery worker processes across 1–2 boxes (each at c=2000)
- 1 PgBouncer in front of Postgres (transaction-pool mode)

---

## 8. Single-call walkthrough

Two paths depending on how far ahead the agent is scheduled. Both flows assume defaults: `SCHEDULER_HOT_WINDOW_SECONDS=2`, `SCHEDULER_PRELOADER_INTERVAL_SECONDS=60`, `SCHEDULER_PRELOADER_WINDOW=5 minutes`.

### A. Hot-path — agent fires within `SCHEDULER_HOT_WINDOW_SECONDS`

```
T+0.000s   SchedulerService.schedule(execution_ts = now+1s)
             ├─ shard = shard_for(agent_id)               -> 7
             ├─ DAO.ensure_partition(today)                -> ok
             ├─ DAO.insert(status=PENDING)                 -> PG row created
             ├─ in hot window? yes (<= 2s)
             ├─ Cache.zadd_one(shard=7, score=T+1s)        -> Redis ZSET updated
             └─ DAO.mark_loaded(...)                       -> PG status=LOADED

   ... ~1 second elapses ...

T+1.025s   Dispatcher (shard 7) poll loop:
             ├─ pop_due Lua (now_ms >= score)              -> returns [agent_id]
             ├─ ZREM from sched:shard:7 + ZADD to claimed:7
             └─ enqueue_agent(agent_id)                    -> Celery broker queue

T+1.028s   Dispatcher continues:
             └─ Cache.zrem_from_claimed(shard=7, agent_id)

T+1.030s   Celery worker BRPOPs the task:
             ├─ DAO.fetch_by_agent_id(agent_id)            -> row, status=LOADED
             ├─ DAO.increment_attempts()
             ├─ _execute_agent_logic()                     -> actual work
             └─ DAO.mark_completed()                       -> PG status=COMPLETED

T+1.030s   -> done, total delay ~30ms past execution_ts
```

### B. Preloader-path — agent fires past `SCHEDULER_HOT_WINDOW_SECONDS`

```
T+0.000s   SchedulerService.schedule(execution_ts = now+120s)
             ├─ shard = shard_for(agent_id)               -> 7
             ├─ DAO.insert(status=PENDING)                 -> PG row created
             ├─ in hot window? no (120s > 2s)
             └─ (no Redis write — stays at status=PENDING)

   ... up to 60s elapses (preloader interval) ...

T+~60s     PreloaderService cycle (per shard, runs sequentially):
             ├─ DAO.fetch_pending_for_shard(window="5 minutes") -> [agent_id, ...]
             ├─ Cache.zadd_bulk(shard=7, items=[...])      -> Redis ZSET updated
             └─ DAO.bulk_mark_loaded(...)                  -> PG status=LOADED

   ... rest of the time until execution_ts ...

T+120.025s Dispatcher (shard 7) poll loop:
             └─ same as path A from here on

T+120.030s -> done, total delay ~30ms past execution_ts
```

---

## 9. Companion documents

- [README.md](README.md) — how to run the system + detailed sections on Database design, Redis design, Celery design
