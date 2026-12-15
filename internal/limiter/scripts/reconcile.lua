-- Idempotent post-stream reconciliation or release.
-- KEYS[1] = {<keyID>}:tpm:<resvMinute>
-- KEYS[2] = {<keyID>}:budget
-- KEYS[3] = {<keyID>}:resv:<reservationID>
-- KEYS[4] = {<keyID>}:resvs
-- ARGV: reservationID, actualTokens, actualCostMicroUSD, mode ('reconcile'|'release')

local resvID = ARGV[1]
local actualTokens = tonumber(ARGV[2])
local actualCost = tonumber(ARGV[3])
local mode = ARGV[4]

local vals = redis.call('HMGET', KEYS[3], 'tokens', 'micro_usd')
if not vals[1] then
    return 0
end

local resTokens = tonumber(vals[1])
local resCost = tonumber(vals[2])

if mode == 'release' then
    actualTokens = 0
    actualCost = 0
end

local deltaTokens = actualTokens - resTokens
local deltaCost = actualCost - resCost

if deltaTokens ~= 0 and redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('INCRBY', KEYS[1], deltaTokens)
end

if deltaCost ~= 0 then
    redis.call('INCRBY', KEYS[2], deltaCost)
end

redis.call('DEL', KEYS[3])
redis.call('ZREM', KEYS[4], resvID)

return 1
