-- 关单后按订单号回补 Redis（spec §5）。只回补"有 DECREASE、没有 INCREASE"的订单，
-- 数量和用户取自扣减流水本身，避免把用户后来新抢到的名额也释放掉。
-- KEYS: 1 stock, 2 buyers, 3 flow；ARGV: 1 orderId
-- 返回: 1 已回补 | 2 之前已回补 | 0 没有扣减流水（交给对账）
local dec = redis.call('HGET', KEYS[3], 'DECREASE_' .. ARGV[1])
if not dec then return 0 end
if redis.call('HEXISTS', KEYS[3], 'INCREASE_' .. ARGV[1]) == 1 then return 2 end
local uid, qty = string.match(dec, '^(%d+)|(%d+)|')
local t = redis.call('TIME')
redis.call('INCRBY', KEYS[1], qty)
redis.call('HINCRBY', KEYS[2], uid, -tonumber(qty))
redis.call('HSET', KEYS[3], 'INCREASE_' .. ARGV[1], uid .. '|' .. qty .. '|' .. (tonumber(t[1]) * 1000))
return 1
