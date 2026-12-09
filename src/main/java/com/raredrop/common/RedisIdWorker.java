package com.raredrop.common;

import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * 订单号：高位为相对 2022-01-01 的秒数，低 32 位为按天自增的 Redis 序列。
 * 订单号必须在落库之前生成：半消息、扣减流水、回查都靠它。
 */
@Component
@RequiredArgsConstructor
public class RedisIdWorker {
    private static final long BEGIN_TIMESTAMP = 1640995200L;
    private static final int COUNT_BITS = 32;

    private final StringRedisTemplate redis;

    public long nextId(String keyPrefix) {
        LocalDateTime now = LocalDateTime.now();
        long timestamp = now.toEpochSecond(ZoneOffset.UTC) - BEGIN_TIMESTAMP;
        String date = now.format(DateTimeFormatter.ofPattern("yyyy:MM:dd"));
        Long count = redis.opsForValue().increment("icr:" + keyPrefix + ":" + date);
        if (count == null) throw new IllegalStateException("生成订单号失败");
        return timestamp << COUNT_BITS | count;
    }
}
