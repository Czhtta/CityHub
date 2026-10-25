package com.hmdp.service.impl;

import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.entity.OrderRequest;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class VoucherOrderCreationTest {
    @Mock
    private VoucherOrderMapper orderMapper;
    @Mock
    private ISeckillVoucherService stockService;

    @Mock private OrderRequestService requests;
    private VoucherOrderServiceImpl orderService;

    @BeforeEach
    void setUp() {
        orderService = new VoucherOrderServiceImpl();
        ReflectionTestUtils.setField(orderService, "baseMapper", orderMapper);
        ReflectionTestUtils.setField(orderService, "requestService", requests);
        ReflectionTestUtils.setField(orderService, "seckillVoucherService", stockService);
    }

    private void processing() {
        OrderRequest request = new OrderRequest();
        request.setState("PROCESSING");
        when(requests.lock(1L, 2L, 3L)).thenReturn(request);
    }

    @Test
    void createsOnlyAnUnpaidOrderWithTheGivenIdentity() {
        processing();
        when(orderMapper.insert(any(VoucherOrder.class))).thenReturn(1);
        when(stockService.update(any(UpdateWrapper.class))).thenReturn(true);

        orderService.createVoucherOrder(1L, 2L, 3L);

        ArgumentCaptor<VoucherOrder> order = ArgumentCaptor.forClass(VoucherOrder.class);
        verify(orderMapper).insert(order.capture());
        assertEquals(1L, order.getValue().getId());
        assertEquals(2L, order.getValue().getUserId());
        assertEquals(3L, order.getValue().getVoucherId());
        assertEquals(1, order.getValue().getStatus());
        assertNull(order.getValue().getPayTime());
        verify(requests).finish(1L, "CREATED", null, false);
    }

    @Test
    void rejectsAnInsertThatDidNotCreateAnOrder() {
        processing();
        assertThrows(IllegalStateException.class, () -> orderService.createVoucherOrder(1L, 2L, 3L));

        verifyNoInteractions(stockService);
    }

    @Test
    void persistsRejectionAndReleaseWhenConditionalStockDeductionFails() {
        processing();
        when(orderMapper.insert(any(VoucherOrder.class))).thenReturn(1);

        when(orderMapper.deleteById(1L)).thenReturn(1);
        orderService.createVoucherOrder(1L, 2L, 3L);
        verify(requests).finish(1L, "REJECTED", "数据库库存不足或优惠券不存在", true);

    }

    @Test
    void rejectedRequestCannotBeRevivedByLateMessage() {
        OrderRequest request = new OrderRequest();
        request.setState("REJECTED");
        when(requests.lock(1L, 2L, 3L)).thenReturn(request);
        orderService.createVoucherOrder(1L, 2L, 3L);
        verifyNoInteractions(orderMapper, stockService);
    }

    @ParameterizedTest
    @CsvSource(value = {"NULL, 2, 3", "1, NULL, 3", "1, 2, NULL", "0, 2, 3", "1, -1, 3", "1, 2, 0"}, nullValues = "NULL")
    void rejectsInvalidIdentityBeforeWriting(Long orderId, Long userId, Long voucherId) {
        assertThrows(IllegalArgumentException.class,
                () -> orderService.createVoucherOrder(orderId, userId, voucherId));

        verifyNoInteractions(orderMapper, stockService);
    }
}
