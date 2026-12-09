
local serverTime = redis.call('TIME')
local now = (tonumber(serverTime[1]) * 1000) + math.floor(tonumber(serverTime[2]) / 1000)
local expired = redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', now, 'LIMIT', 0, ARGV[3])
for i = #expired, 1, -1 do
  local claimID = expired[i]
  local payload = redis.call('HGET', KEYS[2], claimID)
  if payload then
    redis.call('RPUSH', KEYS[1], payload)
  end
  redis.call('HDEL', KEYS[2], claimID)
  redis.call('HDEL', KEYS[3], claimID)
  redis.call('ZREM', KEYS[4], claimID)
end

local expiredTombstones = redis.call('ZRANGEBYSCORE', KEYS[5], '-inf', now, 'LIMIT', 0, ARGV[5])
if #expiredTombstones > 0 then
  redis.call('ZREM', KEYS[5], unpack(expiredTombstones))
end

local pending = math.min(redis.call('LLEN', KEYS[1]), tonumber(ARGV[4]))
if pending == 0 then
  return {}
end
local function claim(payload, claimID)
  redis.call('RPOP', KEYS[1])
  redis.call('HSET', KEYS[2], claimID, payload)
  redis.call('HSET', KEYS[3], claimID, ARGV[1])
  redis.call('ZADD', KEYS[4], now + tonumber(ARGV[2]), claimID)
end
for _ = 1, pending do
  local payload = redis.call('LINDEX', KEYS[1], -1)
  if not payload then
    return {}
  end

  local decodedOK, result = pcall(cjson.decode, payload)
  if not decodedOK or type(result) ~= 'table' or type(result['id']) ~= 'string' or result['id'] == '' then
    local claimID = string.char(0) .. 'unparsable-result' .. string.char(0) .. ARGV[1]
    claim(payload, claimID)
    return {-1, payload, claimID}
  end

  local requestToken = result['request_token']
  if requestToken == nil then
    requestToken = ''
  elseif type(requestToken) ~= 'string' then
    local claimID = string.char(0) .. 'unparsable-result' .. string.char(0) .. ARGV[1]
    claim(payload, claimID)
    return {-1, payload, claimID}
  end

  local claimID = result['id']
  if requestToken ~= '' then
    claimID = claimID .. string.char(0) .. requestToken
  end

  local tombstoneExpiry = redis.call('ZSCORE', KEYS[5], claimID)
  if tombstoneExpiry and tonumber(tombstoneExpiry) <= now then
    redis.call('ZREM', KEYS[5], claimID)
    tombstoneExpiry = false
  end
  if tombstoneExpiry then
    redis.call('RPOP', KEYS[1])
  elseif redis.call('HEXISTS', KEYS[3], claimID) == 1 then
    redis.call('RPOP', KEYS[1])
  else
    claim(payload, claimID)
    return {1, payload, claimID}
  end
end

return {0}
