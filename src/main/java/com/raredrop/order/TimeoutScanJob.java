package com.raredrop.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.raredrop.trade.CloseMessage;
import com.raredrop.trade.Topics;
import lombok.RequiredArgsConstructor;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.messaging.support.MessageBuilder;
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
    private final RocketMQTemplate mq;
    private final ObjectMapper json;

    @Scheduled(fixedDelayString = "${raredrop.close-scan.interval:PT30S}", initialDelayString = "PT20S")
    public void scheduled() {
        RLock lock = redisson.getLock("rd:lock:close-scan");
        if (!lock.tryLock()) return;
        try {
            int closed = scanOnce();
            int resent = resendMissingRestocks();
            if (closed + resent > 0) log.info("timeout scan closed {} orders, resent {} restocks", closed, resent);
        } finally {
            lock.unlock();
        }
    }

    /** 补发丢失的关单回补消息（CloseConsumer 幂等，重复投递无害）。@return 补发数 */
    public int resendMissingRestocks() {
        long lastId = 0;
        int resent = 0;
        while (true) {
            List<TradeOrder> os = orderMapper.findClosedWithoutRestock(lastId, PAGE);
            for (TradeOrder o : os) {
                try {
                    CloseMessage m = new CloseMessage(o.getId(), o.getUserId(), o.getCollectionId(), o.getQty(), o.getCloseType());
                    mq.syncSend(Topics.ORDER_CLOSE, MessageBuilder.withPayload(json.writeValueAsString(m)).build());
                    resent++;
                } catch (Exception e) {
                    log.warn("resend restock for order {} failed", o.getId(), e);
                }
            }
            if (os.size() < PAGE) return resent;
            lastId = os.get(os.size() - 1).getId();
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
