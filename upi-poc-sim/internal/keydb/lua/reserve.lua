-- KEYS[1]=epoch:{remitter} KEYS[2]=txn:{id} KEYS[3]=nd:{remitter} KEYS[4]=cap:{remitter} KEYS[5]=inflight:{remitter}
-- ARGV[1]=myEpoch ARGV[2]=amt ARGV[3]=ttlSec ARGV[4]=nowMs ARGV[5]=ownerDc
-- ARGV[6]=beneficiary ARGV[7]=ingressDc ARGV[8]=remitter ARGV[9]=txnId ARGV[10]=enforceEpoch ARGV[11]=beneficiaryAcc
if ARGV[10] == '1' then
  if redis.call('GET', KEYS[1]) ~= ARGV[1] then
    return {'FENCED'}
  end
end

local st = redis.call('HGET', KEYS[2], 'state')
if st then
  return {'DUPLICATE', st}
end

local amt = tonumber(ARGV[2])
local used = tonumber(redis.call('GET', KEYS[3]) or '0')
local cap = tonumber(redis.call('GET', KEYS[4]) or '0')
if used + amt > cap then
  return {'LIMIT_EXCEEDED'}
end

redis.call('INCRBY', KEYS[3], amt)
redis.call('HSET', KEYS[2],
  'state', 'RESERVED',
  'amt', amt,
  'remitter', ARGV[8],
  'beneficiary', ARGV[6],
  'beneficiaryAcc', ARGV[11] or '',
  'ownerDc', ARGV[5],
  'epoch', ARGV[1],
  'ingressDc', ARGV[7],
  'createdAt', ARGV[4],
  'updatedAt', ARGV[4],
  'released', '0')
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))
redis.call('ZADD', KEYS[5], tonumber(ARGV[4]), ARGV[9])
return {'OK'}
