package com.hmdp.job;

import com.baomidou.mybatisplus.extension.conditions.query.QueryChainWrapper;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.mockito.Mockito.*;

class OrderTimeoutTaskTest {
    @Test
    void scansDatabaseTimeAndContinuesAfterOneCloseFails() {
        IVoucherOrderService orders = mock(IVoucherOrderService.class);
        QueryChainWrapper<VoucherOrder> query = mock(QueryChainWrapper.class, RETURNS_SELF);
        VoucherOrder first = new VoucherOrder().setId(1L);
        VoucherOrder second = new VoucherOrder().setId(2L);
        when(orders.query()).thenReturn(query);
        when(query.eq("status", 1)).thenReturn(query);
        when(query.apply(anyString())).thenReturn(query);
        when(query.orderByAsc("create_time", "id")).thenReturn(query);
        when(query.last(anyString())).thenReturn(query);
        when(query.list()).thenReturn(List.of(first, second));
        when(orders.closeTimeoutOrder(first)).thenThrow(new IllegalStateException("temporary failure"));
        when(orders.closeTimeoutOrder(second)).thenReturn(true);

        new OrderTimeoutTask(orders).closeTimeoutOrders();

        verify(query).eq("status", 1);
        verify(query).apply("create_time <= DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 1 MINUTE)");
        verify(query).last("limit 100");
        verify(orders).closeTimeoutOrder(second);
    }
}
