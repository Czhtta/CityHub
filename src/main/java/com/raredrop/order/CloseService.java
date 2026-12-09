package com.raredrop.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.raredrop.common.BizException;
import com.raredrop.trade.CloseMessage;
import com.raredrop.trade.Topics;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

/**
 * 关单（spec §5）：关单本身是一条事务消息，本地事务 = 状态条件更新；库存回补交给 CloseConsumer 异步执行。
 * 这样"关单成功"与"一定会回补"原子绑定，而回补失败不会让用户取消不了订单。
 */
@Service
@RequiredArgsConstructor
public class CloseService {
    private final TradeOrderMapper orderMapper;
    private final RocketMQTemplate mq;
    private final ObjectMapper json;

    /** @param userId 用户主动取消时校验归属；系统关单传 null */
    @SneakyThrows
    public boolean close(long orderId, String closeType, Long userId) {
        TradeOrder o = orderMapper.selectById(orderId);
        if (o == null || (userId != null && !userId.equals(o.getUserId()))) throw new BizException("订单不存在");
        if (!OrderStatus.WAIT_PAY.equals(o.getStatus())) return false;
        CloseMessage m = new CloseMessage(orderId, o.getUserId(), o.getCollectionId(), o.getQty(), closeType);
        TransactionSendResult r = mq.sendMessageInTransaction(Topics.ORDER_CLOSE,
                MessageBuilder.withPayload(json.writeValueAsString(m)).setHeader(Topics.TX_TYPE, Topics.TX_CLOSE).build(),
                null);
        return r.getLocalTransactionState() == LocalTransactionState.COMMIT_MESSAGE;
    }
}
