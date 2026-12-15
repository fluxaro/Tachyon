-- Fixed 1-minute window rate & budget reservation.
-- Tradeoff: fixed 1m buckets are O(1) and simple vs sliding windows (which
-- allow burstiness at minute boundaries up to 2x limit), acceptable for gateway guardrails.
--
-- KEYS[1] = {<keyID>}:rpm:<unixMinute>
-- KEYS[2] = {<keyID>}:tpm:<unixMinute>
-- KEYS[3] = {<keyID>}:budget
-- KEYS[4] = {<keyID>}:resv:<reservationID>
-- KEYS[5] = {<keyID>}:resvs
-- ARGV: rpmLimit, tpmLimit, budgetLimit, estTokens, estCostMicroUSD, reservationID, nowMinute, nowUnix, retryAfterSeconds

local rpmLimit = tonumber(ARGV[1])
local tpmLimit = tonumber(ARGV[2])
local budgetLimit = tonumber(ARGV[3])
local estTokens = tonumber(ARGV[4])
local estCost = tonumber(ARGV[5])
local resvID = ARGV[6]
local nowMinute = ARGV[7]
local nowUnix = tonumber(ARGV[8])
local retryAfter = tonumber(ARGV[9])

if rpmLimit > 0 then
    local rpm = tonumber(redis.call('GET', KEYS[1]) or '0')
    if (rpm + 1) > rpmLimit then
        return {0, 'rpm', retryAfter}
    end
end

if tpmLimit > 0 then
    local tpm = tonumber(redis.call('GET', KEYS[2]) or '0')
    if (tpm + estTokens) > tpmLimit then
        return {0, 'tpm', retryAfter}
    end
end

if budgetLimit > 0 then
    local spent = tonumber(redis.call('GET', KEYS[3]) or '0')
    if (spent + estCost) > budgetLimit then
        return {0, 'budget', 0}
    end
end

redis.call('INCR', KEYS[1])
redis.call('EXPIRE', KEYS[1], 120)

if estTokens > 0 then
    redis.call('INCRBY', KEYS[2], estTokens)
    redis.call('EXPIRE', KEYS[2], 120)
end

if estCost > 0 then
    redis.call('INCRBY', KEYS[3], estCost)
end

redis.call('HSET', KEYS[4], 'tokens', estTokens, 'micro_usd', estCost, 'minute', nowMinute)
redis.call('EXPIRE', KEYS[4], 900)
redis.call('ZADD', KEYS[5], nowUnix, resvID)

return {1}
