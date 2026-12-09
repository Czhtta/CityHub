package com.raredrop.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.raredrop.common.cache.SoldOutMarker;
import com.raredrop.inventory.RedisInventory;
import com.raredrop.trade.CloseMessage;
import com.raredrop.trade.Topics;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/** 关单后回补库存：先 DB 后 Redis，都按订单号幂等。任一步抛异常 → MQ 重试，已完成的步骤会被幂等跳过。 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(topic = Topics.ORDER_CLOSE, consumerGroup = Topics.CG_CLOSE)
public class CloseConsumer implements RocketMQListener<String> {
    private final OrderWriter writer;
    private final RedisInventory inventory;
    private final OrderStatusMarker marker;
    private final SoldOutMarker soldOut;
    private final ObjectMapper json;

    @Override
    @SneakyThrows
    public void onMessage(String body) {
        CloseMessage m = json.readValue(body, CloseMessage.class);
        writer.restoreDb(m);
        long restored = inventory.restore(m.collectionId(), m.orderId());
        if (restored == 0) {
            log.warn("[ALERT] no Redis DECREASE flow for closed order {}, left to reconciliation", m.orderId());
        } else if (restored == 1) {
            soldOut.clearEverywhere(m.collectionId()); // 名额放回来了，各实例清除售罄标记
        }
        marker.set(m.orderId(), m.userId(), m.collectionId(), OrderStatus.CLOSED);
    }
}
