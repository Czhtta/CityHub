package com.raredrop.inventory;

import com.raredrop.collection.Collection;
import com.raredrop.common.RedisKeys;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.ZoneId;
import java.util.List;
import java.util.Map;

/** Redis 侧库存：预热、Lua 预扣 / 回查 / 回补。key 见 spec §3。 */
@Component
@RequiredArgsConstructor
public class RedisInventory {

    @Getter
    public enum BuyResult {
        OK(0, "抢购成功"), NOT_STARTED(1, "尚未开售"), ENDED(2, "已结束"), LIMIT_EXCEEDED(3, "超出限购数量"),
        SOLD_OUT(4, "已售罄"), INSUFFICIENT(6, "剩余数量不足"), ROLLED_BACK(5, "请求已失效，请重新下单"), NOT_PREHEATED(-1, "藏品不存在或未开售");

        private final int code;
        private final String message;

        BuyResult(int code, String message) { this.code = code; this.message = message; }

        static BuyResult of(Long code) {
            if (code != null) for (BuyResult r : values()) if (r.code == code) return r;
            throw new IllegalStateException("unknown buy.lua result: " + code);
        }
    }

    private static final DefaultRedisScript<Long> BUY = script("lua/buy.lua");
    private static final DefaultRedisScript<Long> RESTORE = script("lua/restore.lua");
    private static final DefaultRedisScript<Long> UNDO = script("lua/undo.lua");

    private final StringRedisTemplate redis;

    private static DefaultRedisScript<Long> script(String path) {
        DefaultRedisScript<Long> s = new DefaultRedisScript<>();
        s.setLocation(new ClassPathResource(path));
        s.setResultType(Long.class);
        return s;
    }

    /** 开售前写入库存与元数据；只能对新上架的藏品调用一次（在售期间 Redis 库存独立维护，不从 DB 覆盖）。 */
    public void preheat(Collection c) {
        long cid = c.getId();
        redis.delete(List.of(RedisKeys.buyers(cid), RedisKeys.flow(cid)));
        redis.opsForHash().putAll(RedisKeys.meta(cid), Map.of(
                "begin", String.valueOf(c.getBeginTime().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli()),
                "end", String.valueOf(c.getEndTime().atZone(ZoneId.systemDefault()).toInstant().toEpochMilli()),
                "limit", String.valueOf(c.getLimitPerUser()),
                "state", c.getState()));
        redis.opsForValue().set(RedisKeys.stock(cid), String.valueOf(c.getStock()));
    }

    /** 该藏品在 Redis 里没有任何库存相关数据（从未预热成功）。 */
    public boolean isEmpty(long cid) {
        Long n = redis.countExistingKeys(RedisKeys.buyKeys(cid));
        return n != null && n == 0;
    }

    public void setState(long cid, String state) {
        redis.opsForHash().put(RedisKeys.meta(cid), "state", state);
    }

    public BuyResult reserve(long cid, long orderId, long userId, int qty) {
        if (qty <= 0) throw new IllegalArgumentException("qty must be positive");
        return BuyResult.of(redis.execute(BUY, RedisKeys.buyKeys(cid),
                String.valueOf(orderId), String.valueOf(userId), String.valueOf(qty), "reserve"));
    }

    /** 事务消息回查：有扣减流水 → OK；否则封口并返回 ROLLED_BACK。 */
    public BuyResult check(long cid, long orderId) {
        return BuyResult.of(redis.execute(BUY, RedisKeys.buyKeys(cid), String.valueOf(orderId), "0", "0", "check"));
    }

    /** @return 1 已回补，2 之前已回补，0 Redis 没有该订单的扣减流水 */
    public long restore(long cid, long orderId) {
        Long r = redis.execute(RESTORE, List.of(RedisKeys.stock(cid), RedisKeys.buyers(cid), RedisKeys.flow(cid)),
                String.valueOf(orderId));
        return r == null ? 0 : r;
    }

    /** 仅供对照组 plain-mq 使用。 */
    public boolean undo(long cid, long orderId) {
        Long r = redis.execute(UNDO, List.of(RedisKeys.stock(cid), RedisKeys.buyers(cid), RedisKeys.flow(cid)),
                String.valueOf(orderId));
        return r != null && r == 1;
    }
}
