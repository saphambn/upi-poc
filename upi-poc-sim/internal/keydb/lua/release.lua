-- KEYS[1]=epoch:{remitter} KEYS[2]=txn:{id} KEYS[3]=nd:{remitter} KEYS[4]=inflight:{remitter}
-- ARGV[1]=myEpoch ARGV[2]=enforceEpoch ARGV[3]=allowedFromCSV ARGV[4]=newState ARGV[5]=nowMs ARGV[6]=txnId
if ARGV[2] == '1' then
  if redis.call('GET', KEYS[1]) ~= ARGV[1] then
    return {'FENCED'}
  end
end

local data = redis.call('HMGET', KEYS[2], 'state', 'released', 'amt')
local cur = data[1]
if not cur then
  return {'BAD_STATE', 'MISSING'}
end
if data[2] == '1' then
  return {'ALREADY_RELEASED'}
end

local allowed = false
for token in string.gmatch(ARGV[3], '([^,]+)') do
  if token == cur then
    allowed = true
    break
  end
end
if not allowed then
  return {'BAD_STATE', cur}
end

local amt = tonumber(data[3])
redis.call('DECRBY', KEYS[3], amt)
redis.call('HSET', KEYS[2], 'state', ARGV[4], 'released', '1', 'updatedAt', ARGV[5])
redis.call('ZREM', KEYS[4], ARGV[6])
return {'OK'}
