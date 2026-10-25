package com.hmdp.listener;

import com.hmdp.service.IVoucherOrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * 超时订单关单消费者（延迟消息驱动）
 * <p>
 * 秒杀下单时发送一条 RocketMQ 延迟消息（delayLevel=5 ≈ 1 分钟，秒杀场景压缩超时窗口），
 * 到期后由服务按数据库时间检查未支付订单，关单并写入 Redis 释放待办。
 * 若延迟消息丢失或提前到达，由数据库定时扫描兜底；Redis 由独立任务幂等释放。
 * </p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQMessageListener(
        topic = "seckill-order-close-topic",
        consumerGroup = "seckill-order-close-consumer",
        selectorExpression = "close"
)
public class OrderTimeoutListener implements RocketMQListener<String> {

    private final IVoucherOrderService voucherOrderService;

    @Override
    public void onMessage(String orderIdStr) {
        Long orderId = Long.valueOf(orderIdStr);
        boolean closed = voucherOrderService.closeTimeoutOrder(orderId);
        log.info("延迟关单消息处理完成，orderId: {}, 关单结果: {}", orderId, closed);
    }
}
