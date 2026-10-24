-- 1.参数列表
--1.1.优惠券id
local voucherId=ARGV[1]
--1.2.用户id
local userId=ARGV[2]
--1.3.订单id
local orderId=ARGV[3]
if not voucherId or not string.match(voucherId, '^[1-9]%d*$')
    or not userId or not string.match(userId, '^[1-9]%d*$')
    or not orderId or not string.match(orderId, '^[1-9]%d*$') then
    return redis.error_reply('positive voucherId, userId and orderId are required')
end
local mode = ARGV[4] or 'reserve'
if mode ~= 'reserve' and mode ~= 'check' then
    return redis.error_reply('invalid reservation mode')
end

-- 事务结果与当前预占分开保留，关单或重新下单不能改变历史回查结论。
local transactionKey = 'seckill:transaction:' .. orderId
local identity = voucherId .. ':' .. userId .. ':'
local decision = redis.call('get', transactionKey)
if decision then
    local savedVoucherId, savedUserId, savedResult = string.match(decision, '^(%d+):(%d+):(-?%d+)$')
    local result = tonumber(savedResult)
    if savedVoucherId ~= voucherId or savedUserId ~= userId or not result or result < -2 or result > 2 then
        return redis.error_reply('invalid transaction identity or result')
    end
    return result
end
if mode == 'check' then
    -- 先封口再回滚，阻止回查之后迟到的本地执行留下孤立预占。
    redis.call('set', transactionKey, identity .. '-2')
    return -2
end

-- 2.数据key
--2.1.库存key
local stockKey='seckill:stock:' .. voucherId
--2.2.订单key
local orderKey='seckill:order:' .. voucherId
-- 用户的当前预占归属，订单号保持字符串，避免大整数精度丢失
local reservationKey='seckill:reservation:' .. voucherId

-- 3.脚本业务
--3.1.判断库存是否充足
local stockValue = redis.call('get', stockKey)
if not stockValue then
    redis.call('set', transactionKey, identity .. '-1')
    return -1
end
if not string.match(stockValue, '^%d+$') then
    return redis.error_reply('invalid stock')
end
local stock = tonumber(stockValue)

if (stock<= 0) then
    redis.call('set', transactionKey, identity .. '1')
    return 1
end
--3.3.判断用户是否下单
local reservedOrderId = redis.call('hget', reservationKey, userId)
if(redis.call('sismember',orderKey,userId)==1 or reservedOrderId) then
    redis.call('set', transactionKey, identity .. '2')
    return 2
end
-- 3.5.扣库存 incrby stockKey -1
redis.call('incrby',stockKey,-1)
-- 3.6.下单(保存)用户 sadd orderKey userId
redis.call('sadd',orderKey,userId)
redis.call('hset',reservationKey,userId,orderId)
-- shortcut: 暂不设 TTL；持久化请求终态和 Broker 回查保留期明确后再增加安全清理。
redis.call('set',transactionKey,identity .. '0')
return 0
