-- 多维度滑动窗口限流（一次请求的 USER / IP / GLOBAL 一起判定）
-- KEYS[i]      第 i 个维度的 ZSet：rd:rl:<dim>:<id>:<rule>
-- ARGV[1]      本次请求的唯一 member（Java 端：实例随机前缀 + 自增序号，同一毫秒的并发请求不会互相覆盖）
-- ARGV[2i]     第 i 个维度窗口内最大请求数
-- ARGV[2i+1]   第 i 个维度窗口长度（毫秒）
-- 返回 0 放行；i > 0 表示第 i 个维度超限（拒绝的请求不写入任何维度，不占配额）
-- shortcut: 多个 key 不保证同 slot，只适用于单节点 Redis；上 Cluster 时改为每个维度单独调用
--           （或给 key 加 {rule} hash tag，代价是整条规则的限流 key 集中到一个节点）。

-- score 用 Redis 服务器时间，避免多实例时钟不一致（Redis 7 默认按效果复制，脚本内可用 TIME）
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

for i, key in ipairs(KEYS) do
    redis.call('ZREMRANGEBYSCORE', key, '-inf', now - tonumber(ARGV[2 * i + 1]))
    if redis.call('ZCARD', key) >= tonumber(ARGV[2 * i]) then
        return i
    end
end

for i, key in ipairs(KEYS) do
    redis.call('ZADD', key, now, ARGV[1])
    -- 略长于窗口，空闲的 key 自动消失
    redis.call('PEXPIRE', key, tonumber(ARGV[2 * i + 1]) + 1000)
end
return 0
