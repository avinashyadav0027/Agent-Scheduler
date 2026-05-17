-- pop_due.lua
--
-- Atomically pops due items from a per-shard scheduling ZSET and parks them
-- in the matching "claimed" ZSET so a janitor can recover them if the
-- dispatcher crashes before successfully enqueuing into Celery.
--
-- KEYS[1] = sched:shard:<N>          (main ZSET, score = execution_ts_ms)
-- KEYS[2] = sched:claimed:<N>        (claimed parking lot ZSET)
-- ARGV[1] = now_ms                   (current epoch milliseconds)
-- ARGV[2] = limit                    (max number of items to pop)
--
-- Returns: array of agent_id strings (possibly empty).

local now   = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])

local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, limit)
if #due == 0 then
  return due
end

redis.call('ZREM', KEYS[1], unpack(due))

local claimed_args = {}
for i, agent_id in ipairs(due) do
  claimed_args[#claimed_args + 1] = now
  claimed_args[#claimed_args + 1] = agent_id
end
redis.call('ZADD', KEYS[2], unpack(claimed_args))

return due
