-- 1.参数列表
--1.1.用户id
local userId=ARGV[1]
--1.2.优惠券id
local voucherId=ARGV[2]
--1.3.待释放的订单id
local orderId=ARGV[3]

-- 2.数据key
--2.1.库存key
local stockKey='seckill:stock:' .. voucherId
--2.2.订单key
local orderKey='seckill:order:' .. voucherId
local reservationKey='seckill:reservation:' .. voucherId

-- 保留释放凭据：响应丢失后，即使用户已重买，旧待办仍能确认完成。
local releasedKey = 'seckill:released:' .. orderId
local identity = voucherId .. ':' .. userId
local released = redis.call('get', releasedKey)
if released then
    if released == identity then return -1 end
    return -2
end

-- 3.脚本业务（关单库存回滚，原子执行）
local reservedOrderId = redis.call('hget', reservationKey, userId)
local hasUser = redis.call('sismember', orderKey, userId)
if not reservedOrderId and hasUser == 0 then
    return -1
end
-- 旧订单或缺少归属的旧数据不能释放当前名额
if not orderId or reservedOrderId ~= orderId or hasUser ~= 1 then
    return -2
end
-- 库存丢失时不能用 INCR 凭空创建；INCR 失败前不删除预占标记
local currentStock = tonumber(redis.call('get', stockKey))
if not currentStock or currentStock < 0 then
    return -3
end
local stock=redis.call('incrby',stockKey,1)
redis.call('srem',orderKey,userId)
redis.call('hdel',reservationKey,userId)
redis.call('set',releasedKey,identity)
return stock
