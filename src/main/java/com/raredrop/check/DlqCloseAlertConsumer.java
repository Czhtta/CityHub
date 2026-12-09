package com.raredrop.check;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.raredrop.trade.CloseMessage;
import com.raredrop.trade.Topics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/** 关单回补消息重试耗尽：告警并登记，由对账 / 扫描兜底补回补。 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(topic = "%DLQ%" + Topics.CG_CLOSE, consumerGroup = "rd-dlq-close-alert-cg")
public class DlqCloseAlertConsumer implements RocketMQListener<String> {
    private final CheckRecordMapper checkMapper;
    private final ObjectMapper json;

    @Override
    public void onMessage(String body) {
        log.error("[ALERT] order-close message dead-lettered: {}", body);
        try {
            CloseMessage m = json.readValue(body, CloseMessage.class);
            checkMapper.insertIgnore(new CheckRecord().setCollectionId(m.collectionId()).setOrderId(m.orderId())
                    .setDiffType("DLQ").setStatus("OPEN").setDetail("order-close retries exhausted"));
        } catch (Exception e) {
            log.error("[ALERT] unparseable dead letter", e);
        }
    }
}
