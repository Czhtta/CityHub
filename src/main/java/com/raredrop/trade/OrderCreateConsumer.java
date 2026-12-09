package com.raredrop.trade;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.raredrop.order.OrderStatus;
import com.raredrop.order.OrderStatusMarker;
import com.raredrop.order.OrderWriter;
import com.raredrop.order.TradeOrder;
import com.raredrop.order.TradeOrderMapper;
import com.raredrop.order.TimeoutScheduler;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;

/**
 * 异步落库（spec §4.4）：订单在这一步才真正生成。
 * DB 异常直接抛出 → MQ 重试，耗尽后进死信（DlqAlertConsumer 告警）。不确定时不做任何补偿。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(topic = Topics.ORDER_CREATE, consumerGroup = Topics.CG_CREATE, consumeThreadNumber = 32)
public class OrderCreateConsumer implements RocketMQListener<String> {
    private final OrderWriter writer;
    private final OrderStatusMarker marker;
    private final TimeoutScheduler timeoutScheduler;
    private final TradeOrderMapper orderMapper;
    private final ObjectMapper json;

    @Value("${raredrop.trade.pay-timeout:15m}")
    private Duration payTimeout;

    @Override
    @SneakyThrows
    public void onMessage(String body) {
        OrderMessage m = json.readValue(body, OrderMessage.class);
        LocalDateTime expireAt = TimeoutScheduler.expireAt(payTimeout);
        try {
            if (writer.create(m, expireAt) == OrderWriter.Outcome.DUPLICATE) {
                // 可能是上次 DB 已提交、写标记/发定时消息前进程挂了：按 DB 状态补齐（重复关单消息无害）
                TradeOrder o = orderMapper.selectById(m.orderId());
                if (o != null) {
                    marker.set(o.getId(), o.getUserId(), o.getCollectionId(), o.getStatus());
                    if (OrderStatus.WAIT_PAY.equals(o.getStatus())) timeoutScheduler.schedule(o.getId(), o.getExpireAt());
                }
                return;
            }
        } catch (OrderWriter.StockMismatchException e) {
            writer.markFailed(m);
            marker.set(m.orderId(), m.userId(), m.collectionId(), OrderStatus.FAILED);
            log.error("[ALERT] Redis reserved but DB stock insufficient, order {} failed; check Redis/DB consistency", m.orderId());
            return;
        }
        marker.set(m.orderId(), m.userId(), m.collectionId(), OrderStatus.WAIT_PAY);
        timeoutScheduler.schedule(m.orderId(), expireAt);
    }
}
