package com.hmdp.service.impl;

import com.hmdp.dto.OrderResultDTO;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.OrderRequest;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.OrderRequestMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.utils.UserHolder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class OrderResultQueryTest {
    private final OrderRequestMapper requests = mock(OrderRequestMapper.class);
    private final VoucherOrderMapper orders = mock(VoucherOrderMapper.class);
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class, RETURNS_DEEP_STUBS);
    private final VoucherOrderServiceImpl service = new VoucherOrderServiceImpl();

    @BeforeEach
    void setUp() {
        UserDTO user = new UserDTO();
        user.setId(2L);
        UserHolder.saveUser(user);
        ReflectionTestUtils.setField(service, "baseMapper", orders);
        ReflectionTestUtils.setField(service, "requestMapper", requests);
        ReflectionTestUtils.setField(service, "stringRedisTemplate", redis);
    }

    @AfterEach
    void clear() { UserHolder.removeUser(); }

    @Test
    void durableRejectionWorksWithoutRedisAndDoesNotExposeAnotherUser() {
        OrderRequest request = new OrderRequest();
        request.setUserId(2L);
        request.setState("REJECTED");
        request.setReason("库存不足");
        when(requests.selectById(1L)).thenReturn(request);
        OrderResultDTO result = (OrderResultDTO) service.queryOrderResult(1L).getData();
        assertEquals("REJECTED", result.state());
        assertEquals("库存不足", result.reason());
        request.setUserId(3L);
        assertFalse(service.queryOrderResult(1L).getSuccess());
        verifyNoInteractions(redis, orders);
    }

    @ParameterizedTest
    @CsvSource({"1,UNPAID", "2,PAID", "3,USED", "4,CLOSED", "5,REFUNDING", "6,REFUNDED"})
    void returnsBusinessOrderStateEvenForLegacyOrder(int status, String state) {
        when(orders.selectById(1L)).thenReturn(new VoucherOrder().setId(1L).setUserId(2L).setStatus(status));
        OrderResultDTO result = (OrderResultDTO) service.queryOrderResult(1L).getData();
        assertEquals(state, result.state());
        assertEquals("1", result.orderId());
        verifyNoInteractions(redis);
    }

    @Test
    void legacyOrderOwnershipIsChecked() {
        when(orders.selectById(1L)).thenReturn(new VoucherOrder().setId(1L).setUserId(3L).setStatus(1));
        assertFalse(service.queryOrderResult(1L).getSuccess());
        verifyNoInteractions(redis);
    }

    @ParameterizedTest
    @CsvSource({"3:2:0,PROCESSING", "3:2:-2,REJECTED", "3:2:1,REJECTED"})
    void inFlightResultIsReadWithoutRunningReservationScript(String saved, String state) {
        when(redis.opsForValue().get("seckill:transaction:1")).thenReturn(saved);
        OrderResultDTO result = (OrderResultDTO) service.queryOrderResult(1L).getData();
        assertEquals(state, result.state());
        verify(redis, never()).execute(any(org.springframework.data.redis.core.script.RedisScript.class), anyList(), any(Object[].class));
    }

    @ParameterizedTest
    @CsvSource(value = {"NULL", "3:4:0", "3:2:bad", "malformed"}, nullValues = "NULL")
    void absentForeignOrCorruptRecordIsNotAConfirmedRejection(String saved) {
        when(redis.opsForValue().get("seckill:transaction:1")).thenReturn(saved);
        assertFalse(service.queryOrderResult(1L).getSuccess());
    }
}
