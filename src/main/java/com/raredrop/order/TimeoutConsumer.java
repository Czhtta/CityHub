package com.raredrop.order;

import com.raredrop.common.BizException;
import com.raredrop.trade.Topics;
import lombok.RequiredArgsConstructor;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@RocketMQMessageListener(topic = Topics.ORDER_TIMEOUT, consumerGroup = Topics.CG_TIMEOUT)
public class TimeoutConsumer implements RocketMQListener<String> {
    private final CloseService closeService;

    @Override
    public void onMessage(String orderId) {
        try {
            closeService.close(Long.parseLong(orderId), OrderStatus.CLOSE_TIMEOUT, null);
        } catch (BizException ignored) {
            // 订单不存在（落库失败的单），无需关闭
        }
    }
}
