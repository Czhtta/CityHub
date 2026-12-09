-- 抢购资格校验 + 预扣（spec §4.1）。先校验、后写入：Lua 中途出错不会回滚已执行的写命令。
-- KEYS: 1 stock, 2 meta, 3 buyers, 4 flow（同一 {cid} hash tag）
-- ARGV: 1 orderId, 2 userId, 3 qty, 4 mode = reserve | check
-- 返回: 0 成功 | 1 未开售 | 2 已结束/已下架 | 3 超出限购 | 4 已售罄（stock=0）| 6 余量不足（0<stock<qty）| 5 已被回查回滚 | -1 未预热
local orderId, userId, qty, mode = ARGV[1], ARGV[2], tonumber(ARGV[3]), ARGV[4]
local dec = 'DECREASE_' .. orderId
local rb = 'ROLLBACK_' .. orderId

-- 幂等：回查与重试都安全
if redis.call('HEXISTS', KEYS[4], rb) == 1 then return 5 end
if redis.call('HEXISTS', KEYS[4], dec) == 1 then return 0 end

-- 用 Redis 服务端时间：各实例时钟不一致，客户端时间也不可信
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

if mode == 'check' then
    -- 回查时没有扣减流水 → 判回滚并封口，防止迟到的本地执行留下孤立预扣（少卖）
    redis.call('HSET', KEYS[4], rb, userId .. '|' .. ARGV[3] .. '|' .. now)
    return 5
end

local stock = tonumber(redis.call('GET', KEYS[1]))
local meta = redis.call('HMGET', KEYS[2], 'begin', 'end', 'limit', 'state')
if not stock or not meta[1] then return -1 end
if meta[4] ~= 'ON' then return 2 end
if now < tonumber(meta[1]) then return 1 end
if now >= tonumber(meta[2]) then return 2 end
-- 先判限购再判库存：已买满的用户重试时应得到"已买过"而不是"售罄"
local bought = tonumber(redis.call('HGET', KEYS[3], userId) or '0')
if bought + qty > tonumber(meta[3]) then return 3 end
if stock <= 0 then return 4 end
-- 区分"售罄"和"余量不够这次的数量"：后者不能触发本地售罄标记，否则一个人反复多买就能把最后几件卡住
if stock < qty then return 6 end

redis.call('DECRBY', KEYS[1], qty)
redis.call('HINCRBY', KEYS[3], userId, qty)
redis.call('HSET', KEYS[4], dec, userId .. '|' .. ARGV[3] .. '|' .. now)
return 0
