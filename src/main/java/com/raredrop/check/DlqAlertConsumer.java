package com.raredrop.check;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.raredrop.trade.OrderMessage;
import com.raredrop.trade.Topics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/** 落库消息重试耗尽进入死信：告警并登记差异，由对账处理（spec §4.4）。 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(topic = "%DLQ%" + Topics.CG_CREATE, consumerGroup = "rd-dlq-alert-cg")
public class DlqAlertConsumer implements RocketMQListener<String> {
    private final CheckRecordMapper checkMapper;
    private final ObjectMapper json;

    @Override
    public void onMessage(String body) {
        log.error("[ALERT] order-create message dead-lettered: {}", body);
        try {
            OrderMessage m = json.readValue(body, OrderMessage.class);
            checkMapper.insertIgnore(new CheckRecord().setCollectionId(m.collectionId()).setOrderId(m.orderId())
                    .setDiffType("DLQ").setStatus("OPEN").setDetail("order-create retries exhausted"));
        } catch (Exception e) {
            log.error("[ALERT] unparseable dead letter", e);
        }
    }
}
