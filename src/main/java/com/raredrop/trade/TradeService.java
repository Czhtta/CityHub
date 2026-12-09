package com.raredrop.trade;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.raredrop.check.SideVerifier;
import com.raredrop.collection.CollectionDetailCache;
import com.raredrop.collection.CollectionVO;
import com.raredrop.common.cache.SoldOutMarker;
import com.raredrop.common.BizException;
import com.raredrop.common.RedisIdWorker;
import com.raredrop.inventory.RedisInventory;
import com.raredrop.inventory.RedisInventory.BuyResult;
import com.raredrop.order.OrderStatus;
import com.raredrop.order.OrderStatusMarker;
import com.raredrop.order.TimeoutScheduler;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDateTime;

/**
 * 抢购编排（spec §4）。raredrop.trade.mode：
 * tx-mq（本方案）| plain-mq（对照：普通消息 + 失败回滚）| sync（对照：同步下单）。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class TradeService {
    public static final int MAX_QTY = 10;

    private final RocketMQTemplate mq;
    private final RedisInventory inventory;
    private final RedisIdWorker idWorker;
    private final CollectionDetailCache detailCache;
    private final SoldOutMarker soldOut;
    private final OrderStatusMarker marker;
    private final TimeoutScheduler timeoutScheduler;
    private final SyncTradeService syncTrade;
    private final FaultInjector fault;
    private final SideVerifier sideVerifier;
    private final ObjectMapper json;

    @Value("${raredrop.trade.mode:tx-mq}")
    private String mode;
    @Value("${raredrop.trade.pay-timeout:15m}")
    private Duration payTimeout;

    public BuyResponse buy(long userId, BuyRequest req) {
        if (req == null || req.collectionId() == null || req.collectionId() <= 0) throw new BizException("藏品 ID 不合法");
        int qty = req.qty() == null ? 1 : req.qty();
        if (qty < 1 || qty > MAX_QTY) throw new BizException("购买数量需在 1~" + MAX_QTY + " 之间");
        long cid = req.collectionId();
        // 售罄后的流量往往比开售时还大：本地标记直接拦掉，不再打到 Redis
        if (soldOut.isSoldOut(cid)) throw new BizException(BuyResult.SOLD_OUT.getMessage());
        CollectionVO c = detailCache.get(cid);
        if (c == null) throw new BizException("藏品不存在");
        OrderMessage m = new OrderMessage(idWorker.nextId("order"), userId, cid, qty, c.price() * qty);
        return switch (mode) {
            case "plain-mq" -> buyPlain(m);
            case "sync" -> buySync(m);
            default -> buyTx(m);
        };
    }

    /** 本方案：先发半消息，本地事务里执行 Lua；结果不确定时返回"处理中"，交给回查，绝不回滚。 */
    private BuyResponse buyTx(OrderMessage m) {
        TxDispatcher.BuyArg arg = new TxDispatcher.BuyArg();
        TransactionSendResult r;
        try {
            r = mq.sendMessageInTransaction(Topics.ORDER_CREATE, message(m, Topics.TX_BUY), arg);
            fault.afterSend();
        } catch (Exception e) {
            if (arg.result == null) {
                // 半消息没发成功（或结果未知），本地事务没执行过：主动回查一次并封口，
                // 有流水就是成功；没有就封口，之后 Broker 的回查和迟到的执行都只会得到"回滚"
                BuyResult checked = inventory.check(m.collectionId(), m.orderId());
                if (checked != BuyResult.OK) throw new BizException("下单失败，请重试");
            }
            log.warn("buy result uncertain, order {} left to broker check", m.orderId(), e);
            sideVerifier.schedule(m.orderId(), m.collectionId());
            return processing(m);
        }
        switch (r.getLocalTransactionState()) {
            case COMMIT_MESSAGE:
                sideVerifier.schedule(m.orderId(), m.collectionId());
                return processing(m);
            case ROLLBACK_MESSAGE:
                throw reject(m.collectionId(), arg.result);
            default: // UNKNOW
                sideVerifier.schedule(m.orderId(), m.collectionId());
                return processing(m);
        }
    }

    /** 对照组：Lua 预扣 → 普通消息；发送"失败"就撤销预扣（发送超时其实可能已经发出去了）。 */
    private BuyResponse buyPlain(OrderMessage m) {
        BuyResult r = inventory.reserve(m.collectionId(), m.orderId(), m.userId(), m.qty());
        if (r != BuyResult.OK) throw reject(m.collectionId(), r);
        if (fault.crashAfterReserve()) return processing(m); // 模拟：预扣后、发消息前进程挂了
        try {
            mq.syncSend(Topics.ORDER_CREATE, message(m, null), 3000);
            fault.afterSend();
        } catch (Exception e) {
            inventory.undo(m.collectionId(), m.orderId());
            throw new BizException("下单失败，请重试");
        }
        return processing(m);
    }

    private BuyResponse buySync(OrderMessage m) {
        LocalDateTime expireAt = TimeoutScheduler.expireAt(payTimeout);
        syncTrade.buy(m, expireAt);
        marker.set(m.orderId(), m.userId(), m.collectionId(), OrderStatus.WAIT_PAY);
        timeoutScheduler.schedule(m.orderId(), expireAt);
        return new BuyResponse(String.valueOf(m.orderId()), OrderStatus.WAIT_PAY);
    }

    private BizException reject(long cid, BuyResult r) {
        if (r == null) return new BizException("下单失败，请重试");
        if (r == BuyResult.SOLD_OUT) soldOut.mark(cid);
        return new BizException(r.getMessage());
    }

    private BuyResponse processing(OrderMessage m) {
        marker.setIfAbsent(m.orderId(), m.userId(), m.collectionId(), OrderStatus.PROCESSING);
        return new BuyResponse(String.valueOf(m.orderId()), OrderStatus.PROCESSING);
    }

    @SneakyThrows
    private Message<String> message(OrderMessage m, String txType) {
        MessageBuilder<String> b = MessageBuilder.withPayload(json.writeValueAsString(m));
        if (txType != null) b.setHeader(Topics.TX_TYPE, txType);
        return b.build();
    }
}
