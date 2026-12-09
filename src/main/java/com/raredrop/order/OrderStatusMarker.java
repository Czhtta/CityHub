package com.raredrop.order;

import com.raredrop.common.RedisKeys;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

/** 订单状态标记 `rd:order:<id>` = `userId|collectionId|STATUS`，供前端轮询，不查库。 */
@Component
@RequiredArgsConstructor
public class OrderStatusMarker {
    private static final Duration TTL = Duration.ofMinutes(30);
    private final StringRedisTemplate redis;

    public record Mark(long userId, long collectionId, String status) {}

    public void set(long orderId, long userId, long cid, String status) {
        redis.opsForValue().set(RedisKeys.orderStatus(orderId), userId + "|" + cid + "|" + status, TTL);
    }

    /** 下单线程写 PROCESSING 时用：消费者可能已先写入 WAIT_PAY，不能覆盖。 */
    public void setIfAbsent(long orderId, long userId, long cid, String status) {
        redis.opsForValue().setIfAbsent(RedisKeys.orderStatus(orderId), userId + "|" + cid + "|" + status, TTL);
    }

    public Mark get(long orderId) {
        String v = redis.opsForValue().get(RedisKeys.orderStatus(orderId));
        if (v == null) return null;
        String[] p = v.split("\\|");
        return new Mark(Long.parseLong(p[0]), Long.parseLong(p[1]), p[2]);
    }
}
