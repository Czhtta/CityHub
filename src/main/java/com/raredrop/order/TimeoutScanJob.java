package com.raredrop.order;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 超时关单兜底扫描。Redisson 锁只为减少多实例重复扫描，不是正确性依据：
 * 就算两个实例同时扫，状态条件更新也保证每个订单只关一次。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TimeoutScanJob {
    static final int PAGE = 500;
    private final TradeOrderMapper orderMapper;
    private final CloseService closeService;
    private final RedissonClient redisson;

    @Scheduled(fixedDelayString = "${raredrop.close-scan.interval:PT30S}", initialDelayString = "PT20S")
    public void scheduled() {
        RLock lock = redisson.getLock("rd:lock:close-scan");
        if (!lock.tryLock()) return;
        try {
            int closed = scanOnce();
            if (closed > 0) log.info("timeout scan closed {} orders", closed);
        } finally {
            lock.unlock();
        }
    }

    /** 游标分页扫完所有已过期的待支付订单。@return 本次关闭数 */
    public int scanOnce() {
        long lastId = 0;
        int closed = 0;
        while (true) {
            List<Long> ids = orderMapper.findExpired(lastId, PAGE);
            for (Long id : ids) {
                try {
                    if (closeService.close(id, OrderStatus.CLOSE_TIMEOUT, null)) closed++;
                } catch (Exception e) {
                    log.warn("close expired order {} failed, retry next round", id, e);
                }
            }
            if (ids.size() < PAGE) return closed;
            lastId = ids.get(ids.size() - 1);
        }
    }
}
