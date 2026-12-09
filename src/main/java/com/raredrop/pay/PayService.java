package com.raredrop.pay;

import cn.hutool.core.lang.UUID;
import com.raredrop.common.BizException;
import com.raredrop.order.*;
import lombok.RequiredArgsConstructor;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Lazy;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

/**
 * 模拟支付（spec §5）。支付与关单靠订单状态条件更新互斥：
 * 关单赢了 → 这笔钱原路退款（库存已释放、CLOSED 是终态，不能改回 PAID）。
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class PayService {
    private final TradeOrderMapper orderMapper;
    private final PayOrderMapper payMapper;
    private final CloseService closeService;
    private final OrderStatusMarker marker;
    /** 经代理调用 onCallback，否则自调用会让 @Transactional 失效（支付流水、改状态、退款不在一个事务里）。 */
    @Lazy @Resource private PayService self;

    /** 用户拉起支付：订单必须已落库、属于本人、未超时；超时则当场关单（被动关单）。 */
    public String pay(long userId, long orderId) {
        TradeOrder o = orderMapper.selectById(orderId);
        if (o == null || o.getUserId() != userId) throw new BizException("订单不存在");
        if (!OrderStatus.WAIT_PAY.equals(o.getStatus())) throw new BizException("订单状态不可支付：" + o.getStatus());
        if (!o.getExpireAt().isAfter(LocalDateTime.now())) {
            closeService.close(orderId, OrderStatus.CLOSE_PAY_CHECK, userId);
            throw new BizException("订单已超时关闭");
        }
        // 模拟渠道：直接同步回调
        return self.onCallback(orderId, "MOCK" + UUID.randomUUID().toString(true), o.getAmount());
    }

    /** 支付渠道回调，按渠道流水号幂等。@return 订单最终状态 PAID，或这笔支付被 REFUNDED */
    @Transactional(rollbackFor = Exception.class)
    public String onCallback(long orderId, String tradeNo, long amount) {
        TradeOrder o = orderMapper.selectById(orderId);
        if (o == null) throw new BizException("订单不存在");
        if (o.getAmount() != amount) throw new BizException("支付金额不符");
        try {
            payMapper.insert(new PayOrder().setOrderId(orderId).setChannelTradeNo(tradeNo).setAmount(amount).setStatus("PAID"));
        } catch (DuplicateKeyException e) {
            return payMapper.findByTradeNo(tradeNo).getStatus(); // 重复回调
        }
        if (orderMapper.markPaid(orderId) == 1) {
            marker.set(orderId, o.getUserId(), o.getCollectionId(), OrderStatus.PAID);
            return OrderStatus.PAID;
        }
        // 订单已关闭（或已被另一笔支付付过）：这笔钱退回
        payMapper.refund(tradeNo);
        log.warn("payment {} for order {} refunded, order status={}", tradeNo, orderId,
                orderMapper.selectById(orderId).getStatus());
        return "REFUNDED";
    }
}
