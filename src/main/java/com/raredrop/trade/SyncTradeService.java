package com.raredrop.trade;

import com.raredrop.collection.Collection;
import com.raredrop.collection.CollectionMapper;
import com.raredrop.common.BizException;
import com.raredrop.inventory.FlowType;
import com.raredrop.inventory.InventoryFlow;
import com.raredrop.inventory.InventoryFlowMapper;
import com.raredrop.order.OrderStatus;
import com.raredrop.order.TradeOrder;
import com.raredrop.order.TradeOrderMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

/** 对照组：同步下单，请求线程内直接扣 DB 库存（ADR-004，仅用于压测对比）。 */
@Service
@RequiredArgsConstructor
public class SyncTradeService {
    private final CollectionMapper collectionMapper;
    private final TradeOrderMapper orderMapper;
    private final InventoryFlowMapper flowMapper;

    @Transactional(rollbackFor = Exception.class)
    public void buy(OrderMessage m, LocalDateTime expireAt) {
        Collection c = collectionMapper.selectById(m.collectionId());
        LocalDateTime now = LocalDateTime.now();
        if (c == null || !"ON".equals(c.getState())) throw new BizException("藏品不存在或未开售");
        if (now.isBefore(c.getBeginTime())) throw new BizException("尚未开售");
        if (!now.isBefore(c.getEndTime())) throw new BizException("已结束");
        // shortcut: 先查后扣不加锁，同一用户并发请求可能超限购；对照组只比吞吐，压测里每个用户只抢一次
        if (orderMapper.sumValidQty(m.userId(), m.collectionId()) + m.qty() > c.getLimitPerUser()) {
            throw new BizException("超出限购数量");
        }
        if (collectionMapper.deduct(m.collectionId(), m.qty()) == 0) throw new BizException("已售罄");
        flowMapper.insert(new InventoryFlow().setCollectionId(m.collectionId()).setOrderId(m.orderId())
                .setOpType(FlowType.DECREASE).setQty(m.qty()));
        orderMapper.insert(new TradeOrder().setId(m.orderId()).setUserId(m.userId()).setCollectionId(m.collectionId())
                .setQty(m.qty()).setAmount(m.amount()).setStatus(OrderStatus.WAIT_PAY).setExpireAt(expireAt));
    }
}
