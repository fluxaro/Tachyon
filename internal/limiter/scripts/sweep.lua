-- Sweep expired/abandoned reservations older than cutoffUnix and refund their budget.
-- KEYS[1] = {<keyID>}:budget
-- KEYS[2] = {<keyID>}:resvs
-- ARGV: cutoffUnix, resvKeyPrefix

local cutoff = ARGV[1]
local prefix = ARGV[2]

local ids = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', cutoff, 'LIMIT', 0, 100)
local swept = 0

for _, id in ipairs(ids) do
    local rkey = prefix .. id
    local cost = tonumber(redis.call('HGET', rkey, 'micro_usd') or '0')
    if cost ~= 0 then
        redis.call('INCRBY', KEYS[1], -cost)
    end
    redis.call('DEL', rkey)
    redis.call('ZREM', KEYS[2], id)
    swept = swept + 1
end

return swept
