package com.raredrop;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.raredrop.collection.Collection;
import com.raredrop.common.RedisKeys;
import com.raredrop.order.*;
import com.raredrop.trade.*;
import com.raredrop.user.User;
import com.raredrop.user.UserService;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import org.apache.rocketmq.spring.core.RocketMQLocalTransactionState;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.test.web.servlet.MockMvc;

import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** 独立审查发现的问题，每条一个回归测试（见 docs/ai-practice.md）。 */
@AutoConfigureMockMvc
class ReviewFixesTest extends IntegrationSupport {
    @Autowired MockMvc mvc;
    @Autowired UserService userService;
    @Autowired TradeService tradeService;
    @Autowired TxDispatcher txDispatcher;
    @Autowired OrderCreateConsumer createConsumer;
    @Autowired TimeoutScanJob scanJob;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;

    private long placeOrder(long cid, long uid, int qty) throws InterruptedException {
        long id = Long.parseLong(tradeService.buy(uid, new BuyRequest(cid, qty)).orderId());
        await("order persisted", 30, () -> orderMapper.selectById(id) != null);
        return id;
    }

    @Test
    void normalUserCannotReachAdminViaPathTricks() throws Exception {
        String token = userService.issueToken(userService.findOrCreate("13900000001"));
        for (String path : new String[]{"/admin/collection/1/off", "/admin;x/collection/1/off"}) {
            mvc.perform(post(path).header("authorization", token)).andExpect(status().isForbidden());
        }
        // 百分号编码的路径在 MockMvc 里不会命中 Controller（404）；关键是不能是 200
        int code = mvc.perform(post("/%61dmin/collection/1/off").header("authorization", token)).andReturn().getResponse().getStatus();
        assertThat(code).isIn(403, 404);
        User admin = new User();
        admin.setId(1L); admin.setNickName("admin"); admin.setRole("ADMIN");
        mvc.perform(post("/admin;x/collection/1/off").header("authorization", userService.issueToken(admin)))
                .andExpect(status().isOk());
    }

    @Test
    void closeCheckWaitsWhileOrderStillWaitPay() throws Exception {
        long cid = newCollection(2, 1);
        long uid = randomUser();
        long id = placeOrder(cid, uid, 1);
        var msg = MessageBuilder.withPayload(json.writeValueAsString(
                new CloseMessage(id, uid, cid, 1, OrderStatus.CLOSE_USER_CANCEL))).setHeader(Topics.TX_TYPE, Topics.TX_CLOSE).build();
        assertThat(txDispatcher.checkLocalTransaction(msg)).isEqualTo(RocketMQLocalTransactionState.UNKNOWN);
        orderMapper.close(id, OrderStatus.CLOSE_USER_CANCEL);
        assertThat(txDispatcher.checkLocalTransaction(msg)).isEqualTo(RocketMQLocalTransactionState.COMMIT);
    }

    @Test
    void buyingMoreThanRemainingDoesNotMarkSoldOut() throws Exception {
        long cid = newCollection(1, 5);
        assertThatThrownBy(() -> tradeService.buy(randomUser(), new BuyRequest(cid, 2))).hasMessage("剩余数量不足");
        placeOrder(cid, randomUser(), 1);
    }

    @Test
    void redeliveryAfterCrashRestoresStatusMarker() throws Exception {
        long cid = newCollection(2, 1);
        long uid = randomUser();
        long id = placeOrder(cid, uid, 1);
        redis.delete(RedisKeys.orderStatus(id)); // 模拟：DB 已提交、写标记前进程挂了
        createConsumer.onMessage(json.writeValueAsString(new OrderMessage(id, uid, cid, 1, 100)));
        assertThat(redis.opsForValue().get(RedisKeys.orderStatus(id))).endsWith("|WAIT_PAY");
        assertThat(orders(cid)).hasSize(1);
    }

    @Test
    void expireAtIsWholeSeconds() throws Exception {
        long cid = newCollection(1, 1);
        long id = placeOrder(cid, randomUser(), 1);
        assertThat(orderMapper.selectById(id).getExpireAt().getNano()).isZero();
    }

    @Test
    void preheatCanBeRetriedOnlyWhenRedisIsEmpty() {
        long cid = adminService.create(new com.raredrop.collection.CollectionForm("retry", null, null, 100L, 3, 1,
                LocalDateTime.now().minusMinutes(1), LocalDateTime.now().plusHours(1)));
        // 模拟：DB 已切 ON，写 Redis 失败
        collectionMapper.update(null, new LambdaUpdateWrapper<Collection>().set(Collection::getState, "ON").eq(Collection::getId, cid));
        adminService.preheat(cid);
        assertThat(redisStock(cid)).isEqualTo(3);
        assertThatThrownBy(() -> adminService.preheat(cid)).hasMessage("藏品不存在或已预热");
    }

    @Test
    void lostCloseMessageIsResentByScan() throws Exception {
        long cid = newCollection(2, 1);
        long id = placeOrder(cid, randomUser(), 1);
        // 模拟：关单 UPDATE 已提交，但关单消息丢了
        jdbc.update("UPDATE trade_order SET status='CLOSED', close_type='TIMEOUT', update_time = NOW() - INTERVAL 2 MINUTE WHERE id=?", id);
        assertThat(scanJob.resendMissingRestocks()).isGreaterThanOrEqualTo(1);
        await("restored", 30, () -> redisStock(cid) == 2 && collection(cid).getStock() == 2);
        assertInvariants(cid);
    }
}
