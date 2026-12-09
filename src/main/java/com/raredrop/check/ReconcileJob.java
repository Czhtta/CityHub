package com.raredrop.check;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.raredrop.collection.Collection;
import com.raredrop.collection.CollectionMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 定时对账：在售、以及结束不到 24 小时的藏品。Redisson 锁只为避免多实例重复对账；
 * 就算重复执行，登记靠唯一键、修复动作（重投 / restore.lua）本身幂等。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ReconcileJob {
    private final ReconcileService reconcileService;
    private final CollectionMapper collectionMapper;
    private final RedissonClient redisson;

    @Scheduled(fixedDelayString = "${raredrop.check.interval:PT5M}", initialDelayString = "PT1M")
    public void scheduled() {
        RLock lock = redisson.getLock("rd:lock:reconcile");
        if (!lock.tryLock()) return;
        try {
            List<Collection> cs = collectionMapper.selectList(new LambdaQueryWrapper<Collection>()
                    .select(Collection::getId).in(Collection::getState, "ON", "OFF")
                    .ge(Collection::getEndTime, LocalDateTime.now().minusHours(24)));
            for (Collection c : cs) {
                try {
                    reconcileService.reconcile(c.getId());
                } catch (Exception e) {
                    log.error("reconcile collection {} failed", c.getId(), e);
                }
            }
        } finally {
            lock.unlock();
        }
    }
}
