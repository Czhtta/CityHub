package com.raredrop.order;

import com.raredrop.trade.Topics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.ZoneId;

/** RocketMQ 5 定时消息：到 expire_at 投递关单。发送失败不影响下单，由 TimeoutScanJob 兜底。 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TimeoutScheduler {
    private final RocketMQTemplate mq;

    public void schedule(long orderId, LocalDateTime expireAt) {
        try {
            long at = expireAt.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
            mq.syncSendDeliverTimeMills(Topics.ORDER_TIMEOUT,
                    MessageBuilder.withPayload(String.valueOf(orderId)).build(), at);
        } catch (Exception e) {
            log.warn("timeout message not sent, scan will close it. orderId={}", orderId, e);
        }
    }
}
