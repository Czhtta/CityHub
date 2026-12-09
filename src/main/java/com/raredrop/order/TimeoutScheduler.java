package com.raredrop.order;

import com.raredrop.trade.Topics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;

/** RocketMQ 5 定时消息：到 expire_at 投递关单。发送失败不影响下单，由 TimeoutScanJob 兜底。 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TimeoutScheduler {
    private final RocketMQTemplate mq;

    /** expire_at 是秒级 DATETIME：先截到整秒，避免 MySQL 把 .5s 以上的小数进位成下一秒。 */
    public static LocalDateTime expireAt(Duration payTimeout) {
        return LocalDateTime.now().plus(payTimeout).withNano(0);
    }

    public void schedule(long orderId, LocalDateTime expireAt) {
        try {
            // 晚 1 秒投递：NOW() 只有秒精度，准点投递时 expire_at <= NOW() 可能还不成立，关单会落空
            long at = expireAt.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli() + 1000;
            mq.syncSendDeliverTimeMills(Topics.ORDER_TIMEOUT,
                    MessageBuilder.withPayload(String.valueOf(orderId)).build(), at);
        } catch (Exception e) {
            log.warn("timeout message not sent, scan will close it. orderId={}", orderId, e);
        }
    }
}
