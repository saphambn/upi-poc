-- KEYS[1]=epoch:{remitter} KEYS[2]=txn:{id} KEYS[3]=inflight:{remitter} KEYS[4]=seq:{remitter} KEYS[5]=outbox:{dc} KEYS[6]=nd:{beneficiary}
-- ARGV[1]=myEpoch ARGV[2]=enforceEpoch ARGV[3]=allowedFromCSV ARGV[4]=newState ARGV[5]=nowMs ARGV[6]=txnId
-- ARGV[7]=emitOutbox (1|0) ARGV[8]=completedAtISO ARGV[9]=runId ARGV[10]=directCredit (1|0)
if ARGV[2] == '1' then
  if redis.call('GET', KEYS[1]) ~= ARGV[1] then
    return {'FENCED'}
  end
end

local cur = redis.call('HGET', KEYS[2], 'state')
if not cur then
  return {'BAD_STATE', 'MISSING'}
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

redis.call('HSET', KEYS[2], 'state', ARGV[4], 'updatedAt', ARGV[5])

if ARGV[7] == '1' and ARGV[4] == 'SUCCESS' then
  redis.call('ZREM', KEYS[3], ARGV[6])
  local seq = redis.call('INCR', KEYS[4])
  local fields = redis.call('HMGET', KEYS[2], 'remitter', 'beneficiary', 'amt', 'ownerDc', 'epoch', 'ingressDc', 'createdAt')
  local remitter = fields[1]
  local beneficiary = fields[2]
  local amt = tonumber(fields[3])
  local ownerDc = fields[4]
  local epoch = tonumber(fields[5]) or 0
  local ingressDc = fields[6] or ownerDc
  local createdAt = tonumber(fields[7]) or tonumber(ARGV[5])

  local txnPayload = cjson.encode({
    txnId = ARGV[6],
    remitterBank = remitter,
    beneficiaryBank = beneficiary,
    amountMinor = amt,
    status = 'SUCCESS',
    ownerDc = ownerDc,
    ingressDc = ingressDc,
    epoch = epoch,
    seq = seq,
    createdAtMs = createdAt,
    completedAt = ARGV[8],
    runId = ARGV[9]
  })
  redis.call('XADD', KEYS[5], '*', 'type', 'txn.completed', 'key', remitter, 'payload', txnPayload)

  if ARGV[10] == '1' then
    redis.call('DECRBY', KEYS[6], amt)
  else
    local creditPayload = cjson.encode({
      txnId = ARGV[6],
      beneficiaryBank = beneficiary,
      amountMinor = amt,
      sourceDc = ownerDc,
      epoch = epoch,
      seq = seq,
      completedAt = ARGV[8],
      runId = ARGV[9]
    })
    redis.call('XADD', KEYS[5], '*', 'type', 'credit.events', 'key', beneficiary, 'payload', creditPayload)
  end
  return {'OK', tostring(seq)}
else
  redis.call('ZADD', KEYS[3], tonumber(ARGV[5]), ARGV[6])
end

return {'OK'}
