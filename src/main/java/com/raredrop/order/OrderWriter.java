package com.raredrop.order;

import com.raredrop.collection.CollectionMapper;
import com.raredrop.inventory.FlowType;
import com.raredrop.inventory.InventoryFlow;
import com.raredrop.inventory.InventoryFlowMapper;
import com.raredrop.trade.CloseMessage;
import com.raredrop.trade.OrderMessage;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

/** DB 侧落库与回补（spec §4.4、§5）。幂等靠 inventory_flow(order_id, op_type) 唯一索引。 */
@Component
@RequiredArgsConstructor
public class OrderWriter {
    private final TradeOrderMapper orderMapper;
    private final InventoryFlowMapper flowMapper;
    private final CollectionMapper collectionMapper;

    public enum Outcome { CREATED, DUPLICATE }

    /** Redis 已预扣成功、但 DB 条件扣减失败：Redis 与 DB 不一致，订单判失败，不回补 Redis（ADR-003）。 */
    public static class StockMismatchException extends RuntimeException {
        public StockMismatchException(String msg) { super(msg); }
    }

    @Transactional(rollbackFor = Exception.class)
    public Outcome create(OrderMessage m, LocalDateTime expireAt) {
        // FAILED 订单没有流水，重投时靠主键识别
        if (orderMapper.selectById(m.orderId()) != null) return Outcome.DUPLICATE;
        try {
            flowMapper.insert(flow(m.collectionId(), m.orderId(), FlowType.DECREASE, m.qty()));
        } catch (DuplicateKeyException e) {
            return Outcome.DUPLICATE;
        }
        if (collectionMapper.deduct(m.collectionId(), m.qty()) == 0) {
            throw new StockMismatchException("DB stock insufficient, orderId=" + m.orderId());
        }
        orderMapper.insert(order(m, OrderStatus.WAIT_PAY, expireAt));
        return Outcome.CREATED;
    }

    public void markFailed(OrderMessage m) {
        orderMapper.insertIgnore(order(m, OrderStatus.FAILED, LocalDateTime.now()));
    }

    /** 关单后回补 DB：先插 INCREASE 流水，冲突说明已回补过。@return 本次是否回补 */
    @Transactional(rollbackFor = Exception.class)
    public boolean restoreDb(CloseMessage m) {
        try {
            flowMapper.insert(flow(m.collectionId(), m.orderId(), FlowType.INCREASE, m.qty()));
        } catch (DuplicateKeyException e) {
            return false;
        }
        if (collectionMapper.restock(m.collectionId(), m.qty()) != 1) {
            throw new IllegalStateException("restock failed, collectionId=" + m.collectionId());
        }
        return true;
    }

    static InventoryFlow flow(long cid, long orderId, String type, int qty) {
        return new InventoryFlow().setCollectionId(cid).setOrderId(orderId).setOpType(type).setQty(qty);
    }

    static TradeOrder order(OrderMessage m, String status, LocalDateTime expireAt) {
        return new TradeOrder().setId(m.orderId()).setUserId(m.userId()).setCollectionId(m.collectionId())
                .setQty(m.qty()).setAmount(m.amount()).setStatus(status).setExpireAt(expireAt);
    }
}
