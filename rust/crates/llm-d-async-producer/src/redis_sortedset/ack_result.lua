
local serverTime = redis.call('TIME')
local now = (tonumber(serverTime[1]) * 1000) + math.floor(tonumber(serverTime[2]) / 1000)
local expiredTombstones = redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', now, 'LIMIT', 0, ARGV[4])
if #expiredTombstones > 0 then
  redis.call('ZREM', KEYS[4], unpack(expiredTombstones))
end
local owner = redis.call('HGET', KEYS[2], ARGV[1])
local expiry = redis.call('ZSCORE', KEYS[3], ARGV[1])
if owner and owner == ARGV[2] and ARGV[2] ~= '' and expiry and tonumber(expiry) > now then
  redis.call('HDEL', KEYS[1], ARGV[1])
  redis.call('HDEL', KEYS[2], ARGV[1])
  redis.call('ZREM', KEYS[3], ARGV[1])
  redis.call('ZADD', KEYS[4], now + tonumber(ARGV[3]), ARGV[1])
  redis.call('PEXPIRE', KEYS[4], ARGV[3])
  return 1
end
local tombstoneExpiry = redis.call('ZSCORE', KEYS[4], ARGV[1])
if tombstoneExpiry and tonumber(tombstoneExpiry) > now then
  return 2
end
if tombstoneExpiry then
  redis.call('ZREM', KEYS[4], ARGV[1])
end
return 0
