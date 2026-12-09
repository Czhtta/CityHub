package com.raredrop.trade;

import com.raredrop.IntegrationSupport;
import com.raredrop.common.BizException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 故障注入复现"普通消息 + 失败回滚"的问题（spec §8，简历"问题发现 → 定位 → 解决"）：
 * 消息其实已发出却报超时 → 代码撤销 Redis 预扣 → 消息照样被消费建单 → Redis 与 DB 流水对不上。
 */
class PlainMqFaultTest extends IntegrationSupport {
    @Autowired TradeService tradeService;
    @Autowired FaultInjector fault;

    @AfterEach
    void reset() {
        fault.setRates(0, 0, 0);
        ReflectionTestUtils.setField(tradeService, "mode", "tx-mq");
    }

    @Test
    void sendTimeoutRollbackLetsSameUserBuyAgainAndBreaksFlowConsistency() throws Exception {
        ReflectionTestUtils.setField(tradeService, "mode", "plain-mq");
        long cid = newCollection(10, 1);
        long uid = randomUser();
        fault.setRates(1.0, 0, 0);
        for (int i = 0; i < 3; i++) {
            try { tradeService.buy(uid, new BuyRequest(cid, 1)); } catch (BizException expected) { }
        }
        // 用户看到 3 次"下单失败"，但 3 条消息都已投递 → DB 里同一用户有 3 笔订单，突破限购 1
        await("orders persisted", 30, () -> orders(cid).size() == 3);
        assertThat(orders(cid)).allMatch(o -> o.getUserId() == uid);
        assertThat(redisValidDecrease(cid)).as("Redis has no flow for those orders").isEmpty();
        assertThat(redisStock(cid)).isEqualTo(10);
        assertThat(collection(cid).getStock()).isEqualTo(7);
    }

    @Test
    void crashAfterReserveLeavesStockStuck() throws Exception {
        ReflectionTestUtils.setField(tradeService, "mode", "plain-mq");
        long cid = newCollection(5, 1);
        fault.setRates(0, 0, 1.0);
        Set<String> ids = new HashSet<>();
        for (int i = 0; i < 5; i++) ids.add(tradeService.buy(randomUser(), new BuyRequest(cid, 1)).orderId());
        Thread.sleep(3000);
        // Redis 显示售罄，但没有任何订单落库 → 少卖
        assertThat(redisStock(cid)).isZero();
        assertThat(orders(cid)).isEmpty();
        assertThat(ids).hasSize(5);
    }

    @Test
    void txModeUnderSameFaultsKeepsInvariants() throws Exception {
        long cid = newCollection(10, 1);
        long uid = randomUser();
        fault.setRates(1.0, 0, 0);
        for (int i = 0; i < 3; i++) {
            try { tradeService.buy(uid, new BuyRequest(cid, 1)); } catch (BizException expected) { }
        }
        await("order persisted", 30, () -> orders(cid).size() == 1);
        Thread.sleep(2000);
        assertThat(orders(cid)).hasSize(1);
        assertInvariants(cid);
    }
}
