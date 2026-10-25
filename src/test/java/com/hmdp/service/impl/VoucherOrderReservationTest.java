package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.conditions.update.UpdateChainWrapper;
import com.hmdp.dto.UserDTO;
import com.hmdp.dto.Result;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.OrderRequest;
import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import java.time.LocalDateTime;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.SeckillStockCache;
import com.hmdp.utils.UserHolder;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.messaging.Message;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class VoucherOrderReservationTest {
    @Mock private StringRedisTemplate redis;
    @Mock private RocketMQTemplate mq;
    @Mock private RedisIdWorker ids;
    @Mock private SeckillStockCache stockCache;
    @Mock private ISeckillVoucherService stockService;
    @Mock private UpdateChainWrapper<VoucherOrder> orderUpdate;
    @Mock private OrderRequestService requests;

    private VoucherOrderServiceImpl orders;

    @BeforeEach
    void setUp() {
        orders = spy(new VoucherOrderServiceImpl());
        ReflectionTestUtils.setField(orders, "stringRedisTemplate", redis);
        ReflectionTestUtils.setField(orders, "requestService", requests);
        ReflectionTestUtils.setField(orders, "rocketMQTemplate", mq);
        ReflectionTestUtils.setField(orders, "redisIdWorker", ids);
        ReflectionTestUtils.setField(orders, "seckillStockCache", stockCache);
        ReflectionTestUtils.setField(orders, "seckillVoucherService", stockService);
    }

    @AfterEach
    void clearUser() {
        UserHolder.removeUser();
    }

    @Test
    void halfMessageSendFailureDoesNotReserveOrReleaseStockAndKeepsOrderId() {
        prepareBuyer();
        when(mq.sendMessageInTransaction(anyString(), any(Message.class), eq(null)))
                .thenThrow(new IllegalStateException("half message acknowledgement lost"));

        assertPending(orders.seckillVoucher(3L));

        verifyNoInteractions(redis, stockCache);
        verify(mq).sendMessageInTransaction(eq("seckill-order-topic:seckill"), any(Message.class), eq(null));
        verifyNoMoreInteractions(mq);
    }

    @Test
    void sendFailureAfterReservationNeverCompensatesAnUncertainTransaction() {
        prepareBuyer();
        when(redis.execute(any(RedisScript.class), eq(Collections.emptyList()), eq("3"), eq("2"), eq("1"), eq("reserve")))
                .thenReturn(0L);
        doAnswer(call -> {
            assertEquals(0L, orders.reserveVoucher(1L, 2L, 3L, false));
            throw new IllegalStateException("commit acknowledgement lost");
        }).when(mq).sendMessageInTransaction(anyString(), any(Message.class), eq(null));

        assertPending(orders.seckillVoucher(3L));

        verify(redis).execute(any(RedisScript.class), eq(Collections.emptyList()), eq("3"), eq("2"), eq("1"), eq("reserve"));
        verifyNoMoreInteractions(redis);
        verify(mq).sendMessageInTransaction(anyString(), any(Message.class), eq(null));
        verifyNoMoreInteractions(mq);
    }

    @ParameterizedTest
    @ValueSource(longs = {-2L, -1L, 1L, 2L})
    void confirmedRollbackReturnsTheSavedRejection(long result) {
        prepareBuyer();
        when(mq.sendMessageInTransaction(anyString(), any(Message.class), eq(null)))
                .thenReturn(sent(LocalTransactionState.ROLLBACK_MESSAGE));
        when(redis.execute(any(RedisScript.class), eq(Collections.emptyList()), eq("3"), eq("2"), eq("1"), eq("check")))
                .thenReturn(result);

        Result response = orders.seckillVoucher(3L);

        assertFalse(response.getSuccess());
        assertEquals(1L, response.getData());
        verify(requests).rejectBeforeReservation(1L, 2L, 3L, result);
        assertEquals(result == 1 ? "库存不足" : result == -1 ? "秒杀已结束或不存在"
                : result == 2 ? "不能重复下单" : "预占已终止，请重试", response.getErrorMsg());
        verifyNoInteractions(stockCache);
        verify(mq).sendMessageInTransaction(anyString(), any(Message.class), eq(null));
        verifyNoMoreInteractions(mq);
    }

    @Test
    void unknownTransactionDoesNotClaimSuccessOrScheduleClose() {
        prepareBuyer();
        when(mq.sendMessageInTransaction(anyString(), any(Message.class), eq(null)))
                .thenReturn(sent(LocalTransactionState.UNKNOW));

        assertPending(orders.seckillVoucher(3L));

        verifyNoInteractions(redis, stockCache);
        verify(mq).sendMessageInTransaction(anyString(), any(Message.class), eq(null));
        verifyNoMoreInteractions(mq);
    }

    @Test
    void committedTransactionStillSucceedsWhenCloseMessageFails() {
        prepareBuyer();
        when(mq.sendMessageInTransaction(anyString(), any(Message.class), eq(null)))
                .thenReturn(sent(LocalTransactionState.COMMIT_MESSAGE));
        doThrow(new IllegalStateException("send failed"))
                .when(mq).syncSend(eq("seckill-order-close-topic:close"), any(Message.class), eq(3000L), eq(5));

        Result response = orders.seckillVoucher(3L);

        assertTrue(response.getSuccess());
        assertEquals(1L, response.getData());
        verifyNoInteractions(redis, stockCache);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(longs = {-3L, 3L, Long.MAX_VALUE})
    void nullOrUnrecognizedReservationResultIsNeverCommitted(Long result) {
        when(redis.execute(any(RedisScript.class), eq(Collections.emptyList()), eq("3"), eq("2"), eq("1"), eq("reserve")))
                .thenReturn(result);

        assertThrows(IllegalStateException.class, () -> orders.reserveVoucher(1L, 2L, 3L, false));

        verifyNoInteractions(mq, stockCache);
    }

    @Test
    void invalidVoucherCannotSendAHalfMessage() {
        assertThrows(IllegalArgumentException.class, () -> orders.seckillVoucher(0L));
        assertThrows(IllegalArgumentException.class, () -> orders.seckillVoucher(null));
        verifyNoInteractions(mq, redis, ids, stockCache);
    }

    @Test
    void closePersistsReleaseWithoutCallingRedis() {
        prepareClose();
        when(stockService.update(any(UpdateWrapper.class))).thenReturn(true);
        assertTrue(orders.closeTimeoutOrder(order()));
        verify(requests).finish(1L, "CREATED", null, true);
        verifyNoInteractions(redis, stockCache);
    }

    @Test
    void failedDatabaseRestorationCannotCommitClose() {
        prepareClose();
        assertThrows(IllegalStateException.class, () -> orders.closeTimeoutOrder(order()));
        verify(requests).lock(1L, 2L, 3L);
        verifyNoMoreInteractions(requests);
        verifyNoInteractions(redis);
    }

    @Test
    void earlyCloseMessageDoesNotCloseYoungOrder() {
        prepareClose();
        when(orderUpdate.update()).thenReturn(false);
        assertFalse(orders.closeTimeoutOrder(1L));
        verify(orderUpdate).apply("create_time <= DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 1 MINUTE)");
        verifyNoInteractions(stockService, redis);
    }

    @Test
    void failedRejectionPersistenceLeavesBrokerResultUnknown() {
        when(redis.execute(any(RedisScript.class), eq(Collections.emptyList()), eq("3"), eq("2"), eq("1"), eq("check")))
                .thenReturn(-2L);
        doThrow(new IllegalStateException("DB unavailable")).when(requests).rejectBeforeReservation(1L, 2L, 3L, -2L);
        assertThrows(IllegalStateException.class, () -> orders.reserveVoucher(1L, 2L, 3L, true));
    }

    private void prepareBuyer() {
        UserDTO user = new UserDTO();
        user.setId(2L);
        UserHolder.saveUser(user);
        when(ids.nextId("order")).thenReturn(1L);
    }

    private void prepareClose() {
        doReturn(order()).when(orders).getById(1L);
        OrderRequest request = new OrderRequest();
        request.setState("CREATED");
        when(requests.lock(1L, 2L, 3L)).thenReturn(request);
        doReturn(orderUpdate).when(orders).update();
        when(orderUpdate.set(anyString(), any())).thenReturn(orderUpdate);
        when(orderUpdate.eq(anyString(), any())).thenReturn(orderUpdate);
        when(orderUpdate.apply(anyString())).thenReturn(orderUpdate);
        when(orderUpdate.update()).thenReturn(true);
    }

    private VoucherOrder order() {
        return new VoucherOrder().setId(1L).setUserId(2L).setVoucherId(3L).setStatus(1).setCreateTime(LocalDateTime.now().minusMinutes(2));
    }

    private TransactionSendResult sent(LocalTransactionState state) {
        TransactionSendResult result = new TransactionSendResult();
        result.setLocalTransactionState(state);
        return result;
    }

    private void assertPending(Result result) {
        assertFalse(result.getSuccess());
        assertTrue(result.getErrorMsg().contains("待确认"));
        assertEquals(1L, result.getData());
    }
}
