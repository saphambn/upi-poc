-- KEYS[1]=epoch:{beneficiary} KEYS[2]=applied:{txnId} KEYS[3]=nd:{beneficiary}
-- ARGV[1]=myEpoch ARGV[2]=enforceEpoch ARGV[3]=amt ARGV[4]=ttlSec
if ARGV[2] == '1' then
  if redis.call('GET', KEYS[1]) ~= ARGV[1] then
    return {'FENCED'}
  end
end

local ok = redis.call('SET', KEYS[2], '1', 'NX', 'EX', tonumber(ARGV[4]))
if not ok then
  return {'DUPLICATE'}
end

redis.call('DECRBY', KEYS[3], tonumber(ARGV[3]))
return {'APPLIED'}
