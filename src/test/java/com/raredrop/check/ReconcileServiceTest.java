package com.raredrop.check;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.raredrop.IntegrationSupport;
import com.raredrop.check.ReconcileService.ReconcileReport;
import com.raredrop.common.RedisKeys;
import com.raredrop.order.CloseService;
import com.raredrop.order.OrderStatus;
import com.raredrop.trade.BuyRequest;
import com.raredrop.trade.TradeService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** 对账故障注入（spec §6 验收）：人为制造各类差异，对账后要么修好（不变量成立），要么登记 MANUAL。 */
class ReconcileServiceTest extends IntegrationSupport {
    @Autowired ReconcileService reconcileService;
    @Autowired TradeService tradeService;
    @Autowired CloseService closeService;
    @Autowired CheckRecordMapper checkMapper;
    @Autowired JdbcTemplate jdbc;

    /** grace=0；DB 时间只到秒，对账会忽略"本秒"内的流水，所以先等过这一秒。 */
    private ReconcileReport reconcile(long cid) throws InterruptedException {
        Thread.sleep(1100);
        return reconcileService.reconcile(cid, Duration.ZERO);
    }

    private long placeOrder(long cid, long uid) throws InterruptedException {
        long id = Long.parseLong(tradeService.buy(uid, new BuyRequest(cid, 1)).orderId());
        await("order persisted", 60, () -> orderMapper.selectById(id) != null);
        return id;
    }

    private List<CheckRecord> records(long cid) {
        // 旁路验证可能为被删掉的订单登记 PENDING_VERIFY，这里只看对账的登记
        return checkMapper.selectList(new LambdaQueryWrapper<CheckRecord>().eq(CheckRecord::getCollectionId, cid)
                .ne(CheckRecord::getDiffType, "PENDING_VERIFY"));
    }

    @Test
    void lostCreateMessageIsRedelivered() throws Exception {
        long cid = newCollection(5, 1);
        placeOrder(cid, randomUser());
        long lost = placeOrder(cid, randomUser());
        // 模拟落库消息丢失：DB 里没有这笔订单、没有流水、库存没扣
        jdbc.update("DELETE FROM trade_order WHERE id = ?", lost);
        jdbc.update("DELETE FROM inventory_flow WHERE order_id = ?", lost);
        jdbc.update("UPDATE collection SET stock = stock + 1 WHERE id = ?", cid);

        ReconcileReport r = reconcile(cid);
        assertThat(r.redisOnly()).isEqualTo(1);
        assertThat(r.fixed()).isEqualTo(1);
        assertThat(r.dbOnly() + r.restoreMissing() + r.totalMismatch()).isZero();
        assertThat(records(cid)).singleElement().satisfies(c -> {
            assertThat(c.getOrderId()).isEqualTo(lost);
            assertThat(c.getDiffType()).isEqualTo("REDIS_ONLY");
            assertThat(c.getStatus()).isEqualTo("FIXED");
            assertThat(c.getDetail()).isEqualTo("redelivered");
        });
        await("order redelivered", 60, () -> orderMapper.selectById(lost) != null);
        assertThat(orderMapper.selectById(lost).getStatus()).isEqualTo(OrderStatus.WAIT_PAY);
        assertInvariants(cid);
        // 修好后再跑：没有新差异
        assertThat(reconcile(cid)).isEqualTo(new ReconcileReport(cid, 0, 0, 0, 0, 0));
        assertThat(records(cid)).hasSize(1);
    }

    @Test
    void redisOnlyWithFailedOrderIsManual() throws Exception {
        long cid = newCollection(5, 1);
        long id = placeOrder(cid, randomUser());
        // 模拟 DB 条件扣减失败：订单 FAILED、无流水、DB 库存未扣
        jdbc.update("DELETE FROM inventory_flow WHERE order_id = ?", id);
        jdbc.update("UPDATE trade_order SET status = 'FAILED' WHERE id = ?", id);
        jdbc.update("UPDATE collection SET stock = stock + 1 WHERE id = ?", cid);
        int stockBefore = redisStock(cid);

        ReconcileReport r = reconcile(cid);
        assertThat(r.redisOnly()).isEqualTo(1);
        assertThat(r.fixed()).isZero();
        assertThat(records(cid)).singleElement().satisfies(c -> {
            assertThat(c.getDiffType()).isEqualTo("REDIS_ONLY");
            assertThat(c.getStatus()).isEqualTo("MANUAL");
        });
        assertThat(redisStock(cid)).as("Redis not restored (ADR-003)").isEqualTo(stockBefore);
    }

    @Test
    void missingRedisRestoreIsReplayed() throws Exception {
        long cid = newCollection(3, 1);
        long uid = randomUser();
        long id = placeOrder(cid, uid);
        assertThat(closeService.close(id, OrderStatus.CLOSE_USER_CANCEL, uid)).isTrue();
        await("restored", 60, () -> redisStock(cid) == 3 && collection(cid).getStock() == 3);
        // 回到"restore.lua 从没执行过"的状态
        redis.opsForHash().delete(RedisKeys.flow(cid), "INCREASE_" + id);
        redis.opsForValue().decrement(RedisKeys.stock(cid), 1);
        redis.opsForHash().increment(RedisKeys.buyers(cid), String.valueOf(uid), 1);

        ReconcileReport r = reconcile(cid);
        assertThat(r.restoreMissing()).isEqualTo(1);
        assertThat(r.fixed()).isEqualTo(1);
        assertThat(r.redisOnly() + r.dbOnly() + r.totalMismatch()).isZero();
        assertThat(records(cid)).singleElement().satisfies(c -> {
            assertThat(c.getDiffType()).isEqualTo("RESTORE_MISSING");
            assertThat(c.getStatus()).isEqualTo("FIXED");
        });
        assertThat(redis.opsForHash().get(RedisKeys.buyers(cid), String.valueOf(uid))).isEqualTo("0");
        assertInvariants(cid);
        assertThat(reconcile(cid)).isEqualTo(new ReconcileReport(cid, 0, 0, 0, 0, 0));
    }

    @Test
    void dbOnlyIsManual() throws Exception {
        long cid = newCollection(3, 1);
        long id = placeOrder(cid, randomUser());
        redis.opsForHash().delete(RedisKeys.flow(cid), "DECREASE_" + id);

        ReconcileReport r = reconcile(cid);
        assertThat(r.dbOnly()).isEqualTo(1);
        assertThat(r.fixed()).isZero();
        assertThat(r.redisOnly() + r.restoreMissing() + r.totalMismatch()).isZero();
        assertThat(records(cid)).singleElement().satisfies(c -> {
            assertThat(c.getOrderId()).isEqualTo(id);
            assertThat(c.getDiffType()).isEqualTo("DB_ONLY");
            assertThat(c.getStatus()).isEqualTo("MANUAL");
        });
        reconcile(cid);
        assertThat(records(cid)).hasSize(1);
    }

    @Test
    void corruptedDbStockIsTotalMismatch() throws Exception {
        long cid = newCollection(3, 1);
        placeOrder(cid, randomUser());
        jdbc.update("UPDATE collection SET stock = stock - 1 WHERE id = ?", cid);

        ReconcileReport r = reconcile(cid);
        assertThat(r).isEqualTo(new ReconcileReport(cid, 0, 0, 0, 1, 0));
        assertThat(records(cid)).singleElement().satisfies(c -> {
            assertThat(c.getOrderId()).isEqualTo(-cid);
            assertThat(c.getDiffType()).isEqualTo("TOTAL_MISMATCH");
            assertThat(c.getStatus()).isEqualTo("MANUAL");
        });
    }

    @Test
    void cleanCollectionProducesNoRecords() throws Exception {
        long cid = newCollection(5, 1);
        long uid = randomUser();
        long canceled = placeOrder(cid, uid);
        placeOrder(cid, randomUser());
        placeOrder(cid, randomUser());
        assertThat(closeService.close(canceled, OrderStatus.CLOSE_USER_CANCEL, uid)).isTrue();
        await("restored", 60, () -> redisStock(cid) == 3 && collection(cid).getStock() == 3);
        assertInvariants(cid);

        ReconcileReport empty = new ReconcileReport(cid, 0, 0, 0, 0, 0);
        assertThat(reconcile(cid)).isEqualTo(empty);
        assertThat(reconcile(cid)).isEqualTo(empty);
        assertThat(records(cid)).isEmpty();
    }
}
