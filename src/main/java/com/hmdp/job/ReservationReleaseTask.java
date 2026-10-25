package com.hmdp.job;

import com.hmdp.entity.OrderRequest;
import com.hmdp.mapper.OrderRequestMapper;
import com.hmdp.utils.SeckillStockCache;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Collections;

@Slf4j
@Component
@RequiredArgsConstructor
public class ReservationReleaseTask {
    private static final DefaultRedisScript<Long> RELEASE = new DefaultRedisScript<>();
    static {
        RELEASE.setLocation(new ClassPathResource("restore.lua"));
        RELEASE.setResultType(Long.class);
    }
    private final OrderRequestMapper requests;
    private final StringRedisTemplate redis;
    private final SeckillStockCache stockCache;

    @Scheduled(fixedDelay = 5_000, initialDelay = 5_000)
    public void releaseReservations() {
        for (OrderRequest request : requests.pendingReleases()) {
            try {
                Long result = redis.execute(RELEASE, Collections.emptyList(),
                        request.getUserId().toString(), request.getVoucherId().toString(), request.getOrderId().toString());
                if (result == null || result < -1) {
                    throw new IllegalStateException("Redis 预占无法安全释放，result: " + result);
                }
                stockCache.invalidate(request.getVoucherId());
                requests.completeRelease(request.getOrderId());
            } catch (Exception e) {
                log.warn("预占释放失败，保留待办重试，orderId: {}", request.getOrderId(), e);
                try {
                    requests.retryRelease(request.getOrderId());
                } catch (Exception retryFailure) {
                    log.warn("更新释放重试时间失败，orderId: {}", request.getOrderId(), retryFailure);
                }
            }
        }
    }
}
