package com.hmdp.listener;

import com.hmdp.service.IVoucherOrderService;
import org.apache.rocketmq.spring.core.RocketMQLocalTransactionState;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SeckillTransactionListenerTest {
    private static final String JSON = "{\"id\":1,\"userId\":2,\"voucherId\":3,\"status\":4}";

    @Mock private IVoucherOrderService orders;

    private SeckillTransactionListener listener;

    @BeforeEach
    void setUp() {
        listener = new SeckillTransactionListener(orders);
    }

    @Test
    void executesReservationUsingOnlyIdentityFromBytePayload() {
        when(orders.reserveVoucher(1L, 2L, 3L, false)).thenReturn(0L);

        assertEquals(RocketMQLocalTransactionState.COMMIT,
                listener.executeLocalTransaction(message(JSON), null));

        verify(orders).reserveVoucher(1L, 2L, 3L, false);
        verifyNoMoreInteractions(orders);
    }

    @Test
    void checkUsesReservationOutcomeWithoutQueryingDatabase() {
        when(orders.reserveVoucher(1L, 2L, 3L, true)).thenReturn(0L);

        assertEquals(RocketMQLocalTransactionState.COMMIT, listener.checkLocalTransaction(message(JSON)));

        verify(orders).reserveVoucher(1L, 2L, 3L, true);
        verifyNoMoreInteractions(orders);
    }

    @Test
    void acceptsStringPayloadForTheSameIdentity() {
        when(orders.reserveVoucher(1L, 2L, 3L, false)).thenReturn(0L);

        assertEquals(RocketMQLocalTransactionState.COMMIT,
                listener.executeLocalTransaction(MessageBuilder.withPayload(JSON).build(), null));
    }

    @ParameterizedTest
    @ValueSource(longs = {-2L, -1L, 1L, 2L})
    void rollsBackOnlyKnownRejectedOutcomes(long result) {
        when(orders.reserveVoucher(1L, 2L, 3L, false)).thenReturn(result);
        when(orders.reserveVoucher(1L, 2L, 3L, true)).thenReturn(result);

        assertEquals(RocketMQLocalTransactionState.ROLLBACK,
                listener.executeLocalTransaction(message(JSON), null));
        assertEquals(RocketMQLocalTransactionState.ROLLBACK, listener.checkLocalTransaction(message(JSON)));
    }

    @ParameterizedTest
    @ValueSource(longs = {-3L, 3L, Long.MAX_VALUE})
    void leavesUnrecognizedOutcomesUnknown(long result) {
        when(orders.reserveVoucher(1L, 2L, 3L, false)).thenReturn(result);
        when(orders.reserveVoucher(1L, 2L, 3L, true)).thenReturn(result);

        assertEquals(RocketMQLocalTransactionState.UNKNOWN,
                listener.executeLocalTransaction(message(JSON), null));
        assertEquals(RocketMQLocalTransactionState.UNKNOWN, listener.checkLocalTransaction(message(JSON)));
    }

    @Test
    void leavesRedisFailureOrNullScriptResultUnknown() {
        when(orders.reserveVoucher(1L, 2L, 3L, false))
                .thenThrow(new IllegalStateException("Redis unavailable"));
        when(orders.reserveVoucher(1L, 2L, 3L, true))
                .thenThrow(new IllegalStateException("null script result"));

        assertEquals(RocketMQLocalTransactionState.UNKNOWN,
                listener.executeLocalTransaction(message(JSON), null));
        assertEquals(RocketMQLocalTransactionState.UNKNOWN, listener.checkLocalTransaction(message(JSON)));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "not-json", "{}", "{\"id\":1,\"userId\":2}",
            "{\"id\":null,\"userId\":2,\"voucherId\":3}",
            "{\"id\":0,\"userId\":2,\"voucherId\":3}",
            "{\"id\":1,\"userId\":-2,\"voucherId\":3}",
            "{\"id\":1,\"userId\":2,\"voucherId\":0}",
            "{\"id\":1.5,\"userId\":2,\"voucherId\":3}",
            "{\"id\":\"invalid\",\"userId\":2,\"voucherId\":3}",
            "{\"id\":9223372036854775808,\"userId\":2,\"voucherId\":3}"
    })
    void malformedIdentityDoesNotReachReservationService(String json) {
        assertEquals(RocketMQLocalTransactionState.UNKNOWN,
                listener.executeLocalTransaction(message(json), null));
        assertEquals(RocketMQLocalTransactionState.UNKNOWN, listener.checkLocalTransaction(message(json)));

        verifyNoInteractions(orders);
    }

    @Test
    void nullMessageAndUnsupportedPayloadRemainUnknown() {
        assertEquals(RocketMQLocalTransactionState.UNKNOWN, listener.executeLocalTransaction(null, null));
        assertEquals(RocketMQLocalTransactionState.UNKNOWN,
                listener.checkLocalTransaction(MessageBuilder.withPayload(123).build()));

        verifyNoInteractions(orders);
    }

    private Message<byte[]> message(String json) {
        return MessageBuilder.withPayload(json.getBytes(StandardCharsets.UTF_8)).build();
    }
}
