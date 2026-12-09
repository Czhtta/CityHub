-- 对照组 plain-mq 专用：普通消息"发送失败"后撤销预扣（这正是常见写法的问题所在：
-- 发送超时不代表没发出去，撤销后消息照样会被消费 → Redis 多放出名额）。
-- KEYS: 1 stock, 2 buyers, 3 flow；ARGV: 1 orderId。返回 1 已撤销 | 0 无可撤销
local dec = redis.call('HGET', KEYS[3], 'DECREASE_' .. ARGV[1])
if not dec then return 0 end
local uid, qty = string.match(dec, '^(%d+)|(%d+)|')
redis.call('INCRBY', KEYS[1], qty)
redis.call('HINCRBY', KEYS[2], uid, -tonumber(qty))
redis.call('HDEL', KEYS[3], 'DECREASE_' .. ARGV[1])
return 1
