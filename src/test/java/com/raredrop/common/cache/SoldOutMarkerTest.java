package com.raredrop.common.cache;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class SoldOutMarkerTest {
    @Autowired SoldOutMarker marker;
    @Autowired InvalidationBus bus;
    @Autowired StringRedisTemplate redis;
    @Autowired RedisConnectionFactory connectionFactory;

    /** 模拟另一个实例：独立的订阅连接与本地状态 */
    InvalidationBus otherBus;
    long cid = ThreadLocalRandom.current().nextLong(1_000_000_000L, 2_000_000_000L);

    @BeforeEach
    void setUp() {
        otherBus = new InvalidationBus(redis, connectionFactory);
    }

    @AfterEach
    void tearDown() throws Exception {
        otherBus.close();
    }

    @Test
    void markExpiresAfterTtl() throws Exception {
        SoldOutMarker shortLived = new SoldOutMarker(otherBus, Duration.ofMillis(200));
        assertThat(shortLived.isSoldOut(cid)).isFalse();
        shortLived.mark(cid);
        assertThat(shortLived.isSoldOut(cid)).isTrue();
        Thread.sleep(300);
        assertThat(shortLived.isSoldOut(cid)).isFalse();
    }

    @Test
    void clearEverywhereReachesOtherInstance() throws Exception {
        SoldOutMarker other = new SoldOutMarker(otherBus, Duration.ofSeconds(5));
        marker.mark(cid);
        other.mark(cid);
        marker.clearEverywhere(cid);
        assertThat(marker.isSoldOut(cid)).isFalse();
        assertThat(eventually(() -> !other.isSoldOut(cid))).isTrue();
    }

    @Test
    void publisherReceivesItsOwnMessage() throws Exception {
        marker.mark(cid);
        // 走 Redis 往返而不是 clearEverywhere 的本地删除，证明 Pub/Sub 会投递给发布者自己的订阅
        bus.publish("soldout-clear:" + cid);
        assertThat(eventually(() -> !marker.isSoldOut(cid))).isTrue();
    }

    static boolean eventually(BooleanSupplier cond) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 3000;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) return true;
            Thread.sleep(20);
        }
        return false;
    }
}
