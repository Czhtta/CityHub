package com.raredrop.trade;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.raredrop.inventory.RedisInventory;
import com.raredrop.inventory.RedisInventory.BuyResult;
import com.raredrop.order.OrderStatus;
import com.raredrop.order.TradeOrder;
import com.raredrop.order.TradeOrderMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQTransactionListener;
import org.apache.rocketmq.spring.core.RocketMQLocalTransactionListener;
import org.apache.rocketmq.spring.core.RocketMQLocalTransactionState;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

import static org.apache.rocketmq.spring.core.RocketMQLocalTransactionState.*;

/**
 * 事务消息的本地事务与回查（ADR-002：按 TX_TYPE 分发）。
 * BUY：本地事务 = buy.lua 预扣；回查依据 = Lua 写下的扣减流水。
 * CLOSE：本地事务 = 订单状态条件更新；回查依据 = 订单是否已 CLOSED。
 * 结果不确定（异常）一律返回 UNKNOWN 交给回查，绝不当成失败。
 */
@Slf4j
@Component
@RequiredArgsConstructor
@RocketMQTransactionListener(corePoolSize = 4, maximumPoolSize = 8)
public class TxDispatcher implements RocketMQLocalTransactionListener {

    /** 下单线程与本地事务之间传递 Lua 结果（sendMessageInTransaction 在调用线程内同步执行本地事务）。 */
    public static final class BuyArg {
        volatile BuyResult result;
    }

    private final RedisInventory inventory;
    private final TradeOrderMapper orderMapper;
    private final FaultInjector fault;
    private final ObjectMapper json;

    @Override
    public RocketMQLocalTransactionState executeLocalTransaction(Message msg, Object arg) {
        try {
            if (isBuy(msg)) {
                OrderMessage m = json.readValue(body(msg), OrderMessage.class);
                BuyResult r = inventory.reserve(m.collectionId(), m.orderId(), m.userId(), m.qty());
                if (arg instanceof BuyArg a) a.result = r;
                if (r != BuyResult.OK) return ROLLBACK;
                return fault.loseCommit() ? UNKNOWN : COMMIT;
            }
            CloseMessage m = json.readValue(body(msg), CloseMessage.class);
            return orderMapper.close(m.orderId(), m.closeType()) == 1 ? COMMIT : ROLLBACK;
        } catch (Exception e) {
            log.warn("local transaction result unknown, broker will check back", e);
            return UNKNOWN;
        }
    }

    @Override
    public RocketMQLocalTransactionState checkLocalTransaction(Message msg) {
        try {
            if (isBuy(msg)) {
                OrderMessage m = json.readValue(body(msg), OrderMessage.class);
                BuyResult r = inventory.check(m.collectionId(), m.orderId());
                log.info("tx check BUY order={} -> {}", m.orderId(), r);
                return r == BuyResult.OK ? COMMIT : ROLLBACK;
            }
            CloseMessage m = json.readValue(body(msg), CloseMessage.class);
            TradeOrder o = orderMapper.selectById(m.orderId());
            if (o == null) return ROLLBACK;
            if (OrderStatus.CLOSED.equals(o.getStatus())) return COMMIT;
            // 仍是 WAIT_PAY：本地 UPDATE 可能还在等行锁，此时判回滚会让迟到的关单丢掉回补。继续等下一次回查。
            return OrderStatus.WAIT_PAY.equals(o.getStatus()) ? UNKNOWN : ROLLBACK;
        } catch (Exception e) {
            log.warn("tx check failed, broker will retry", e);
            return UNKNOWN;
        }
    }

    private static boolean isBuy(Message<?> msg) {
        Object type = msg.getHeaders().get(Topics.TX_TYPE);
        if (type == null) throw new IllegalArgumentException("missing TX_TYPE header");
        return Topics.TX_BUY.equals(type.toString());
    }

    private static String body(Message<?> msg) {
        Object p = msg.getPayload();
        return p instanceof byte[] b ? new String(b, StandardCharsets.UTF_8) : p.toString();
    }
}
