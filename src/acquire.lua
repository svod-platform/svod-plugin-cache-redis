-- Slots: connection, global user, shared resource; then circuit and connection rate.
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local circuit = KEYS[4]
local rate = KEYS[5]
local until_ms, probe, epoch = unpack(redis.call('HMGET', circuit, 'until', 'probe', 'epoch'))
local retry_at = tonumber(until_ms) or 0
if probe then
    local probe_expiry = redis.call('ZSCORE', KEYS[1], probe)
    retry_at = math.max(retry_at, tonumber(probe_expiry) or 0)
end

local function wait_for_slot(key, cap)
    redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
    local count = redis.call('ZCARD', key)
    if count >= cap then
        -- A runtime override can lower the cap below the current number of leases.
        local rank = count - cap
        local next_slot = redis.call('ZRANGE', key, rank, rank, 'WITHSCORES')
        retry_at = math.max(retry_at, tonumber(next_slot[2]))
    end
end

for i = 1, 3 do
    wait_for_slot(KEYS[i], tonumber(ARGV[i + 1]))
end
wait_for_slot(rate, tonumber(ARGV[5]))
if retry_at > now then
    return {math.ceil((retry_at - now) / 1000), ''}
end

local token = ARGV[1]
local function add_slot(key, expires)
    redis.call('ZADD', key, expires, token)
    -- A shorter new lease must not expire sibling leases in the same slot set.
    local last = redis.call('ZRANGE', key, -1, -1, 'WITHSCORES')
    redis.call('PEXPIREAT', key, last[2])
end

local expires = now + tonumber(ARGV[6])
for i = 1, 3 do
    add_slot(KEYS[i], expires)
end
add_slot(rate, now + 1000)
if until_ms then
    redis.call('HSET', circuit, 'probe', token)
end
return {0, epoch or ''}
