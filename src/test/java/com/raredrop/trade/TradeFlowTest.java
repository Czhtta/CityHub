package com.raredrop.trade;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.raredrop.IntegrationSupport;
import com.raredrop.common.BizException;
import com.raredrop.common.RedisKeys;
import com.raredrop.order.OrderStatus;
import com.raredrop.order.TradeOrder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** 抢购 → 事务消息 → 异步落库（spec §4 验收）。 */
class TradeFlowTest extends IntegrationSupport {
    @Autowired TradeService tradeService;
    @Autowired OrderCreateConsumer createConsumer;
    @Autowired FaultInjector fault;
    @Autowired ObjectMapper json;

    @AfterEach
    void resetFaults() { fault.setRates(0, 0, 0); }

    @Test
    void concurrentBuyersGetExactlySupply() throws Exception {
        int supply = 50, buyers = 300;
        long cid = newCollection(supply, 1);
        ExecutorService pool = Executors.newFixedThreadPool(64);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger accepted = new AtomicInteger();
        List<Future<?>> fs = new ArrayList<>();
        for (int i = 0; i < buyers; i++) {
            long uid = randomUser();
            fs.add(pool.submit(() -> {
                start.await();
                try {
                    tradeService.buy(uid, new BuyRequest(cid, 1));
                    accepted.incrementAndGet();
                } catch (BizException ignored) { }
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : fs) f.get(60, TimeUnit.SECONDS);
        pool.shutdown();
        assertThat(accepted.get()).isEqualTo(supply);
        await("all orders persisted", 30, () -> orders(cid).size() == supply);
        assertThat(orders(cid)).allMatch(o -> OrderStatus.WAIT_PAY.equals(o.getStatus()));
        assertInvariants(cid);
    }

    @Test
    void rejectsWithReason() {
        long cid = newCollection(1, 1);
        long uid = randomUser();
        tradeService.buy(uid, new BuyRequest(cid, 1));
        assertThatThrownBy(() -> tradeService.buy(uid, new BuyRequest(cid, 1))).hasMessage("超出限购数量");
        assertThatThrownBy(() -> tradeService.buy(randomUser(), new BuyRequest(cid, 1))).hasMessage("已售罄");
    }

    @Test
    void lostCommitIsResolvedByBrokerCheck() throws Exception {
        long cid = newCollection(10, 1);
        fault.setRates(0, 1.0, 0);
        BuyResponse r = tradeService.buy(randomUser(), new BuyRequest(cid, 1));
        fault.setRates(0, 0, 0);
        assertThat(r.status()).isEqualTo(OrderStatus.PROCESSING);
        long orderId = Long.parseLong(r.orderId());
        // 回查间隔 6s（deploy/broker.conf），按扣减流水判定 COMMIT
        await("broker check commits", 60, () -> orderMapper.selectById(orderId) != null);
        assertInvariants(cid);
    }

    @Test
    void sendTimeoutInTxModeNeitherOversellsNorUndersells() throws Exception {
        long cid = newCollection(20, 1);
        fault.setRates(1.0, 0, 0);
        for (int i = 0; i < 20; i++) tradeService.buy(randomUser(), new BuyRequest(cid, 1));
        fault.setRates(0, 0, 0);
        assertThatThrownBy(() -> tradeService.buy(randomUser(), new BuyRequest(cid, 1))).hasMessage("已售罄");
        await("orders persisted", 30, () -> orders(cid).size() == 20);
        assertInvariants(cid);
    }

    @Test
    void duplicateDeliveryCreatesOneOrder() throws Exception {
        long cid = newCollection(5, 1);
        long uid = randomUser();
        BuyResponse r = tradeService.buy(uid, new BuyRequest(cid, 1));
        long orderId = Long.parseLong(r.orderId());
        await("order persisted", 30, () -> orderMapper.selectById(orderId) != null);
        String body = json.writeValueAsString(new OrderMessage(orderId, uid, cid, 1, 100));
        createConsumer.onMessage(body);
        createConsumer.onMessage(body);
        assertThat(orders(cid)).hasSize(1);
        assertThat(collection(cid).getStock()).isEqualTo(4);
        assertInvariants(cid);
    }

    @Test
    void dbStockMismatchFailsOrderWithoutRestoringRedis() throws Exception {
        long cid = newCollection(5, 1);
        collectionMapper.deduct(cid, 5); // 人为制造 Redis 有货、DB 没货
        BuyResponse r = tradeService.buy(randomUser(), new BuyRequest(cid, 1));
        long orderId = Long.parseLong(r.orderId());
        await("order marked failed", 30, () -> {
            TradeOrder o = orderMapper.selectById(orderId);
            return o != null && OrderStatus.FAILED.equals(o.getStatus());
        });
        assertThat(redisStock(cid)).as("ADR-003: do not restore Redis").isEqualTo(4);
        assertThat(dbValidDecrease(cid)).isEmpty();
    }

    @Test
    void preheatOnlyOnce() {
        long cid = newCollection(5, 1);
        tradeService.buy(randomUser(), new BuyRequest(cid, 1));
        assertThatThrownBy(() -> adminService.preheat(cid)).hasMessage("藏品不存在或已预热");
        assertThat(redis.opsForValue().get(RedisKeys.stock(cid))).isEqualTo("4");
    }
}
