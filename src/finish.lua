local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local token = ARGV[1]
local expires = redis.call('ZSCORE', KEYS[1], token)
for i = 1, 3 do
    redis.call('ZREM', KEYS[i], token)
end
if not expires or tonumber(expires) <= now then
    return 0
end

local circuit = KEYS[4]
local probe, epoch, until_ms = unpack(redis.call('HMGET', circuit, 'probe', 'epoch', 'until'))
local is_probe = probe == token
local outcome = ARGV[3]
if is_probe then
    redis.call('HDEL', circuit, 'probe')
end

local function open(secs)
    local deadline = math.max(now + secs * 1000, tonumber(until_ms) or 0)
    redis.call('HSET', circuit, 'until', deadline, 'epoch', token)
    redis.call('HDEL', circuit, 'failures', 'probe')
end

local current = (epoch or '') == ARGV[2]
if outcome == 'throttled' and (current or until_ms) then
    open(tonumber(ARGV[4]))
elseif not current then
    return 0
elseif outcome == 'failed' then
    if is_probe or redis.call('HINCRBY', circuit, 'failures', 1) >= tonumber(ARGV[5]) then
        open(tonumber(ARGV[6]))
    end
elseif outcome == 'success' then
    if is_probe then
        -- Fence out pre-cooldown requests that finish after this probe.
        redis.call('HSET', circuit, 'epoch', token)
        redis.call('HDEL', circuit, 'until')
    end
    redis.call('HDEL', circuit, 'failures')
end
return 0
