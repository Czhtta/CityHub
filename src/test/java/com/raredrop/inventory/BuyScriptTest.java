package com.raredrop.inventory;

import com.raredrop.collection.Collection;
import com.raredrop.common.RedisKeys;
import com.raredrop.inventory.RedisInventory.BuyResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** buy.lua / restore.lua / undo.lua 直接跑在真实 Redis 上（spec §4.1 验收）。 */
@SpringBootTest
class BuyScriptTest {
    @Autowired RedisInventory inventory;
    @Autowired StringRedisTemplate redis;

    private final long cid = ThreadLocalRandom.current().nextLong(1_000_000_000L, 2_000_000_000L);

    @AfterEach
    void clean() { redis.delete(RedisKeys.buyKeys(cid)); }

    private void preheat(int stock, int limit, LocalDateTime begin, LocalDateTime end) {
        Collection c = new Collection().setId(cid).setStock(stock).setTotalSupply(stock)
                .setLimitPerUser(limit).setBeginTime(begin).setEndTime(end).setState("ON");
        inventory.preheat(c);
    }

    private void onSale(int stock, int limit) {
        preheat(stock, limit, LocalDateTime.now().minusMinutes(1), LocalDateTime.now().plusHours(1));
    }

    private int stock() { return Integer.parseInt(redis.opsForValue().get(RedisKeys.stock(cid))); }

    @Test
    void reserveIsIdempotentPerOrder() {
        onSale(10, 5);
        assertThat(inventory.reserve(cid, 1L, 7L, 2)).isEqualTo(BuyResult.OK);
        assertThat(inventory.reserve(cid, 1L, 7L, 2)).isEqualTo(BuyResult.OK);
        assertThat(stock()).isEqualTo(8);
        assertThat(redis.opsForHash().get(RedisKeys.buyers(cid), "7")).isEqualTo("2");
    }

    @Test
    void enforcesPerUserLimitBeforeStock() {
        onSale(1, 1);
        assertThat(inventory.reserve(cid, 1L, 7L, 1)).isEqualTo(BuyResult.OK);
        // 已买满的用户重试时应得到"超出限购"，而不是"售罄"
        assertThat(inventory.reserve(cid, 2L, 7L, 1)).isEqualTo(BuyResult.LIMIT_EXCEEDED);
        assertThat(inventory.reserve(cid, 3L, 8L, 1)).isEqualTo(BuyResult.SOLD_OUT);
        assertThat(stock()).isZero();
    }

    @Test
    void insufficientIsNotSoldOut() {
        onSale(1, 5);
        assertThat(inventory.reserve(cid, 1L, 7L, 2)).isEqualTo(BuyResult.INSUFFICIENT);
        assertThat(inventory.reserve(cid, 2L, 7L, 1)).isEqualTo(BuyResult.OK);
        assertThat(inventory.reserve(cid, 3L, 8L, 1)).isEqualTo(BuyResult.SOLD_OUT);
    }

    @Test
    void rejectsOutsideSaleWindowAndWhenNotPreheated() {
        assertThat(inventory.reserve(cid, 1L, 7L, 1)).isEqualTo(BuyResult.NOT_PREHEATED);
        preheat(5, 1, LocalDateTime.now().plusMinutes(5), LocalDateTime.now().plusHours(1));
        assertThat(inventory.reserve(cid, 1L, 7L, 1)).isEqualTo(BuyResult.NOT_STARTED);
        redis.delete(RedisKeys.buyKeys(cid));
        preheat(5, 1, LocalDateTime.now().minusHours(2), LocalDateTime.now().minusHours(1));
        assertThat(inventory.reserve(cid, 1L, 7L, 1)).isEqualTo(BuyResult.ENDED);
        assertThat(stock()).isEqualTo(5);
    }

    @Test
    void checkSealsUnknownOrderSoLateReserveDoesNothing() {
        onSale(5, 1);
        assertThat(inventory.check(cid, 9L)).isEqualTo(BuyResult.ROLLED_BACK);
        assertThat(inventory.reserve(cid, 9L, 7L, 1)).isEqualTo(BuyResult.ROLLED_BACK);
        assertThat(stock()).isEqualTo(5);
        assertThat(inventory.reserve(cid, 10L, 7L, 1)).isEqualTo(BuyResult.OK);
        assertThat(inventory.check(cid, 10L)).isEqualTo(BuyResult.OK);
    }

    @Test
    void restoreIsIdempotentAndKeyedByOrder() {
        onSale(5, 2);
        inventory.reserve(cid, 1L, 7L, 1);
        inventory.reserve(cid, 2L, 7L, 1);
        assertThat(inventory.restore(cid, 1L)).isEqualTo(1);
        assertThat(inventory.restore(cid, 1L)).isEqualTo(2);
        assertThat(inventory.restore(cid, 99L)).isZero();
        assertThat(stock()).isEqualTo(4);
        // 只释放订单 1 的份额，订单 2 仍占着
        assertThat(redis.opsForHash().get(RedisKeys.buyers(cid), "7")).isEqualTo("1");
    }

    @Test
    void undoRemovesReservation() {
        onSale(5, 1);
        inventory.reserve(cid, 1L, 7L, 1);
        assertThat(inventory.undo(cid, 1L)).isTrue();
        assertThat(inventory.undo(cid, 1L)).isFalse();
        assertThat(stock()).isEqualTo(5);
        assertThat(inventory.reserve(cid, 2L, 7L, 1)).isEqualTo(BuyResult.OK);
    }

    @Test
    void concurrentBuyersNeverOversell() throws Exception {
        int supply = 50, users = 400;
        onSale(supply, 1);
        ExecutorService pool = Executors.newFixedThreadPool(64);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger ok = new AtomicInteger();
        List<Future<?>> fs = new ArrayList<>();
        for (int i = 0; i < users; i++) {
            long uid = i % 300; // 部分用户重复抢，检验限购
            long oid = i + 1;
            fs.add(pool.submit(() -> {
                start.await();
                if (inventory.reserve(cid, oid, uid, 1) == BuyResult.OK) ok.incrementAndGet();
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : fs) f.get(30, TimeUnit.SECONDS);
        pool.shutdown();
        assertThat(ok.get()).isEqualTo(supply);
        assertThat(stock()).isZero();
        assertThat(redis.opsForHash().size(RedisKeys.flow(cid))).isEqualTo(supply);
        assertThat(redis.opsForHash().values(RedisKeys.buyers(cid))).allMatch("1"::equals);
    }
}
