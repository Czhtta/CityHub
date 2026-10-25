package com.hmdp.job;

import com.hmdp.entity.OrderRequest;
import com.hmdp.mapper.OrderRequestMapper;
import com.hmdp.utils.SeckillStockCache;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.Collections;
import java.util.List;

import static org.mockito.Mockito.*;

class ReservationReleaseTaskTest {
    private final OrderRequestMapper requests = mock(OrderRequestMapper.class);
    private final StringRedisTemplate redis = mock(StringRedisTemplate.class);
    private final SeckillStockCache cache = mock(SeckillStockCache.class);
    private final ReservationReleaseTask task = new ReservationReleaseTask(requests, redis, cache);

    @BeforeEach
    void setUp() {
        OrderRequest request = new OrderRequest();
        request.setOrderId(1L); request.setUserId(2L); request.setVoucherId(3L);
        when(requests.pendingReleases()).thenReturn(List.of(request));
    }

    @ParameterizedTest
    @ValueSource(longs = {1, -1})
    void marksSuccessfulOrRepeatedReleaseComplete(long result) {
        when(redis.execute(any(RedisScript.class), eq(Collections.emptyList()), eq("2"), eq("3"), eq("1")))
                .thenReturn(result);
        task.releaseReservations();
        verify(requests).completeRelease(1L);
        verify(cache).invalidate(3L);
        verify(requests, never()).retryRelease(anyLong());
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(longs = {-2, -3})
    void keepsUnsafeOrUnknownReleasePending(Long result) {
        when(redis.execute(any(RedisScript.class), eq(Collections.emptyList()), eq("2"), eq("3"), eq("1")))
                .thenReturn(result);
        task.releaseReservations();
        verify(requests).retryRelease(1L);
        verify(requests, never()).completeRelease(anyLong());
    }

    @Test
    void databaseAckFailureRetriesTheSameOrder() {
        when(redis.execute(any(RedisScript.class), eq(Collections.emptyList()), eq("2"), eq("3"), eq("1")))
                .thenReturn(1L, -1L);
        doThrow(new IllegalStateException("DB unavailable")).doReturn(1).when(requests).completeRelease(1L);
        task.releaseReservations();
        task.releaseReservations();
        verify(requests, times(2)).completeRelease(1L);
        verify(requests).retryRelease(1L);
    }

    @Test
    void redisUnavailableKeepsDurableTask() {
        when(redis.execute(any(RedisScript.class), eq(Collections.emptyList()), eq("2"), eq("3"), eq("1")))
                .thenThrow(new IllegalStateException("Redis unavailable"));
        task.releaseReservations();
        verify(requests).retryRelease(1L);
        verify(requests, never()).completeRelease(anyLong());
    }
}
