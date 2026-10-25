package com.hmdp.listener;

import com.hmdp.service.IVoucherOrderService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DuplicateKeyException;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

@ExtendWith(MockitoExtension.class)
class SeckillVoucherListenerTest {
    private static final String MESSAGE = "{\"id\":1,\"userId\":2,\"voucherId\":3}";

    @Mock
    private IVoucherOrderService orderService;

    private SeckillVoucherListener listener;

    @BeforeEach
    void setUp() {
        listener = new SeckillVoucherListener(orderService);
    }

    @Test
    void passesOnlyOrderIdentityToTransactionalService() {
        listener.onMessage("{\"id\":1,\"userId\":2,\"voucherId\":3,\"status\":4,\"payType\":3}");

        verify(orderService).createVoucherOrder(1L, 2L, 3L);
        verifyNoMoreInteractions(orderService);
    }

    @Test
    void propagatesUnclassifiedUniqueConflictForRetry() {
        DuplicateKeyException failure = new DuplicateKeyException("unclassified conflict");
        doThrow(failure).when(orderService).createVoucherOrder(1L, 2L, 3L);
        assertSame(failure, assertThrows(DuplicateKeyException.class, () -> listener.onMessage(MESSAGE)));
        verify(orderService).createVoucherOrder(1L, 2L, 3L);
        verifyNoMoreInteractions(orderService);
    }

    @Test
    void propagatesInfrastructureFailureForMqRetry() {
        IllegalStateException failure = new IllegalStateException("database unavailable");
        doThrow(failure).when(orderService).createVoucherOrder(1L, 2L, 3L);

        assertSame(failure, assertThrows(IllegalStateException.class, () -> listener.onMessage(MESSAGE)));

        verify(orderService).createVoucherOrder(1L, 2L, 3L);
        verifyNoMoreInteractions(orderService);
    }
}
