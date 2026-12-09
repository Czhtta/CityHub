package com.raredrop.check;

import com.raredrop.common.RedisKeys;
import com.raredrop.order.TradeOrderMapper;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * 旁路验证（spec §6）：抢购返回"处理中"后延迟检查 DB 是否已有该订单，没有就登记 PENDING_VERIFY 并告警。
 * 内存调度，尽力而为：进程重启时排队中的验证直接丢失，积压超过上限时新的验证被丢弃——漏掉的由对账兜底。
 */
@Slf4j
@Component
public class SideVerifier {
    static final int MAX_PENDING = 50_000;

    private final TradeOrderMapper orderMapper;
    private final CheckRecordMapper checkMapper;
    private final StringRedisTemplate redis;
    private final Duration delay;
    private final ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, r -> {
        Thread t = Executors.defaultThreadFactory().newThread(r);
        t.setName("side-verifier");
        t.setDaemon(true);
        return t;
    });

    public SideVerifier(TradeOrderMapper orderMapper, CheckRecordMapper checkMapper, StringRedisTemplate redis,
                        @Value("${raredrop.check.side-verify-delay:5s}") Duration delay) {
        this.orderMapper = orderMapper;
        this.checkMapper = checkMapper;
        this.redis = redis;
        this.delay = delay;
    }

    public void schedule(long orderId, long cid) {
        schedule(orderId, cid, delay);
    }

    void schedule(long orderId, long cid, Duration delay) {
        if (executor.getQueue().size() >= MAX_PENDING) {
            log.warn("side verification queue full, skip order {} (reconcile will cover it)", orderId);
            return;
        }
        executor.schedule(() -> verify(orderId, cid), delay.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void verify(long orderId, long cid) {
        try {
            if (orderMapper.selectById(orderId) != null) return;
            // 回查已封口（ROLLBACK_）说明根本没预扣，不是差异
            if (redis.opsForHash().hasKey(RedisKeys.flow(cid), "ROLLBACK_" + orderId)) return;
            log.warn("order {} (collection {}) not in DB after buy, recorded PENDING_VERIFY", orderId, cid);
            checkMapper.insertIgnore(new CheckRecord().setCollectionId(cid).setOrderId(orderId)
                    .setDiffType("PENDING_VERIFY").setStatus("OPEN").setDetail("order not in DB after buy"));
        } catch (Exception e) {
            log.warn("side verification of order {} failed", orderId, e);
        }
    }

    @PreDestroy
    void shutdown() {
        executor.shutdownNow();
    }
}
