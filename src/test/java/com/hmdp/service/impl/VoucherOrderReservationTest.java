package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.conditions.update.UpdateChainWrapper;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.SeckillStockCache;
import com.hmdp.utils.UserHolder;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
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

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class VoucherOrderReservationTest {
    @Mock private StringRedisTemplate redis;
    @Mock private RocketMQTemplate mq;
    @Mock private RedisIdWorker ids;
    @Mock private SeckillStockCache stockCache;
    @Mock private ISeckillVoucherService stockService;
    @Mock private UpdateChainWrapper<VoucherOrder> orderUpdate;
    @Mock private UpdateChainWrapper<SeckillVoucher> stockUpdate;

    private VoucherOrderServiceImpl orders;

    @BeforeEach
    void setUp() {
        orders = spy(new VoucherOrderServiceImpl());
        ReflectionTestUtils.setField(orders, "stringRedisTemplate", redis);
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
    void unknownReservationResultDoesNotSendAnOrderMessage() {
        prepareBuyer();

        assertThrows(IllegalStateException.class, () -> orders.seckillVoucher(3L));

        verifyNoInteractions(mq, stockCache);
    }

    @Test
    void sendFailureReleasesOnlyTheOriginalOrderReservation() {
        prepareBuyer();
        when(redis.execute(any(RedisScript.class), eq(Collections.emptyList()), eq("3"), eq("2"), eq("1")))
                .thenReturn(0L);
        when(redis.execute(any(RedisScript.class), eq(Collections.emptyList()), eq("2"), eq("3"), eq("1")))
                .thenReturn(1L);
        doThrow(new IllegalStateException("send failed"))
                .when(mq).syncSend(anyString(), any(Message.class), eq(3000L), eq(0));

        assertThrows(RuntimeException.class, () -> orders.seckillVoucher(3L));

        verify(redis).execute(any(RedisScript.class), eq(Collections.emptyList()), eq("2"), eq("3"), eq("1"));
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, -1L})
    void closeReleasesTheGivenOrderAndAcceptsAnAlreadyReleasedReservation(Long result) {
        prepareClose(result);

        assertTrue(orders.closeTimeoutOrder(order()));

        verify(redis).execute(any(RedisScript.class), eq(Collections.emptyList()), eq("2"), eq("3"), eq("1"));
        verify(stockCache).invalidate(3L);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(longs = {-2L, -3L})
    void closeDoesNotReportSuccessWhenReservationReleaseIsUnsafe(Long result) {
        prepareClose(result);

        assertThrows(IllegalStateException.class, () -> orders.closeTimeoutOrder(order()));

        verifyNoInteractions(stockCache);
    }

    private void prepareBuyer() {
        UserDTO user = new UserDTO();
        user.setId(2L);
        UserHolder.saveUser(user);
        when(ids.nextId("order")).thenReturn(1L);
    }

    private void prepareClose(Long result) {
        doReturn(orderUpdate).when(orders).update();
        when(orderUpdate.set(anyString(), any())).thenReturn(orderUpdate);
        when(orderUpdate.eq(anyString(), any())).thenReturn(orderUpdate);
        when(orderUpdate.update()).thenReturn(true);
        when(stockService.update()).thenReturn(stockUpdate);
        when(stockUpdate.setSql(anyString())).thenReturn(stockUpdate);
        when(stockUpdate.eq(anyString(), any())).thenReturn(stockUpdate);
        when(stockUpdate.update()).thenReturn(true);
        when(redis.execute(any(RedisScript.class), eq(Collections.emptyList()), eq("2"), eq("3"), eq("1")))
                .thenReturn(result);
    }

    private VoucherOrder order() {
        return new VoucherOrder().setId(1L).setUserId(2L).setVoucherId(3L).setStatus(1);
    }
}
