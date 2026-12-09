package com.raredrop.order;

import com.raredrop.IntegrationSupport;
import com.raredrop.pay.PayOrder;
import com.raredrop.pay.PayOrderMapper;
import com.raredrop.pay.PayService;
import com.raredrop.trade.BuyRequest;
import com.raredrop.trade.CloseMessage;
import com.raredrop.trade.TradeService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

/** 支付、取消、超时关单、库存回补（spec §5 验收）。 */
class OrderLifecycleTest extends IntegrationSupport {
    @Autowired TradeService tradeService;
    @Autowired CloseService closeService;
    @Autowired CloseConsumer closeConsumer;
    @Autowired PayService payService;
    @Autowired PayOrderMapper payMapper;
    @Autowired TimeoutScanJob scanJob;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;

    private long placeOrder(long cid, long uid) throws InterruptedException {
        long id = Long.parseLong(tradeService.buy(uid, new BuyRequest(cid, 1)).orderId());
        await("order persisted", 30, () -> orderMapper.selectById(id) != null);
        return id;
    }

    @Test
    void cancelRestoresStockOnceOnBothSides() throws Exception {
        long cid = newCollection(3, 1);
        long uid = randomUser();
        long id = placeOrder(cid, uid);
        assertThat(closeService.close(id, OrderStatus.CLOSE_USER_CANCEL, uid)).isTrue();
        assertThat(closeService.close(id, OrderStatus.CLOSE_USER_CANCEL, uid)).isFalse();
        await("restored", 30, () -> redisStock(cid) == 3 && collection(cid).getStock() == 3);
        // 消息重复投递：不能重复回补
        String body = json.writeValueAsString(new CloseMessage(id, uid, cid, 1, OrderStatus.CLOSE_USER_CANCEL));
        closeConsumer.onMessage(body);
        closeConsumer.onMessage(body);
        assertThat(redisStock(cid)).isEqualTo(3);
        assertThat(collection(cid).getStock()).isEqualTo(3);
        assertInvariants(cid);
        // 名额释放后同一用户可以再买
        placeOrder(cid, uid);
        assertInvariants(cid);
    }

    @Test
    void cannotCancelSomeoneElsesOrder() throws Exception {
        long cid = newCollection(3, 1);
        long id = placeOrder(cid, randomUser());
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> closeService.close(id, OrderStatus.CLOSE_USER_CANCEL, randomUser())).hasMessage("订单不存在");
    }

    @Test
    void payAndCloseRaceHasOneWinnerAndLoserIsRefunded() throws Exception {
        for (int round = 0; round < 10; round++) {
            long cid = newCollection(1, 1);
            long uid = randomUser();
            long id = placeOrder(cid, uid);
            CyclicBarrier barrier = new CyclicBarrier(2);
            ExecutorService pool = Executors.newFixedThreadPool(2);
            Future<String> pay = pool.submit(() -> { barrier.await(); return payService.onCallback(id, "T" + id, 100); });
            Future<Boolean> close = pool.submit(() -> { barrier.await(); return closeService.close(id, OrderStatus.CLOSE_USER_CANCEL, uid); });
            String payResult = pay.get(30, TimeUnit.SECONDS);
            boolean closed = close.get(30, TimeUnit.SECONDS);
            pool.shutdown();
            TradeOrder o = orderMapper.selectById(id);
            PayOrder p = payMapper.findByTradeNo("T" + id);
            if (closed) {
                assertThat(o.getStatus()).isEqualTo(OrderStatus.CLOSED);
                assertThat(payResult).isEqualTo("REFUNDED");
                assertThat(p.getStatus()).isEqualTo("REFUNDED");
                await("restored", 30, () -> redisStock(cid) == 1);
            } else {
                assertThat(o.getStatus()).isEqualTo(OrderStatus.PAID);
                assertThat(payResult).isEqualTo(OrderStatus.PAID);
            }
            assertInvariants(cid);
        }
    }

    @Test
    void duplicateCallbackIsIdempotent() throws Exception {
        long cid = newCollection(1, 1);
        long id = placeOrder(cid, randomUser());
        assertThat(payService.onCallback(id, "DUP" + id, 100)).isEqualTo(OrderStatus.PAID);
        assertThat(payService.onCallback(id, "DUP" + id, 100)).isEqualTo("PAID");
        assertThat(payMapper.selectCount(new LambdaQueryWrapper<PayOrder>().eq(PayOrder::getOrderId, id))).isEqualTo(1);
    }

    @Test
    void scanClosesAllExpiredOrdersAcrossPages() throws Exception {
        int n = TimeoutScanJob.PAGE + 37;
        long cid = newCollection(n, n);
        long uid = randomUser();
        for (int i = 0; i < n; i++) tradeService.buy(uid, new BuyRequest(cid, 1));
        await("orders persisted", 60, () -> orders(cid).size() == n);
        jdbc.update("UPDATE trade_order SET expire_at = ? WHERE collection_id = ?", LocalDateTime.now().minusMinutes(1), cid);
        scanJob.scanOnce();
        List<TradeOrder> os = orders(cid);
        assertThat(os).allMatch(o -> OrderStatus.CLOSED.equals(o.getStatus()) && OrderStatus.CLOSE_TIMEOUT.equals(o.getCloseType()));
        await("all restored", 60, () -> redisStock(cid) == n && collection(cid).getStock() == n);
        assertInvariants(cid);
    }

    @Test
    void payingAnExpiredOrderClosesIt() throws Exception {
        long cid = newCollection(1, 1);
        long uid = randomUser();
        long id = placeOrder(cid, uid);
        jdbc.update("UPDATE trade_order SET expire_at = ? WHERE id = ?", LocalDateTime.now().minusSeconds(1), id);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> payService.pay(uid, id)).hasMessage("订单已超时关闭");
        assertThat(orderMapper.selectById(id).getCloseType()).isEqualTo(OrderStatus.CLOSE_PAY_CHECK);
        await("restored", 30, () -> redisStock(cid) == 1);
    }
}
