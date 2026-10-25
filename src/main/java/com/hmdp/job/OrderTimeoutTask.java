package com.hmdp.job;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 超时未支付订单定时扫描（兜底）
 * <p>
 * 主关单链路是 RocketMQ 延迟消息（{@code OrderTimeoutListener}，下单时按超时阈值发送），
 * 若延迟消息丢失 / 消费失败，本任务兜底扫描"超时（1 分钟）且仍为未支付"的订单关闭。
 * 关单逻辑统一走 {@link IVoucherOrderService#closeTimeoutOrder(VoucherOrder)}（乐观锁 + 幂等），
 * 与支付回调互斥，不误关已支付订单。
 * </p>
 * <p>定时扫描依赖 {@code tb_voucher_order(status, create_time)} 联合索引，见 {@code db/hmdp.sql} 末尾。</p>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderTimeoutTask {

    private final IVoucherOrderService voucherOrderService;

    /** 订单状态：未支付（与 tb_voucher_order.status 对应） */
    private static final int STATUS_UNPAID = 1;

    /** 单批处理上限，避免一次查询拖垮数据库 */
    private static final int BATCH_SIZE = 100;

    /**
     * 每 30 秒执行一次（fixedDelay：上次执行完再等 30s，避免任务堆叠）。
     * <p>秒杀超时窗口压缩到 1 分钟后，扫描需更及时才能兜住延迟消息丢失的场景；
     * 数据库是到期订单的依据，Redis 丢失或不可用不影响扫描。</p>
     */
    @Scheduled(fixedDelay = 30_000, initialDelay = 15_000)
    public void closeTimeoutOrders() {
        // 1.查出超时未支付订单（仅未支付状态，limit 控制批次大小）
        List<VoucherOrder> orders = voucherOrderService.query()
                .eq("status", STATUS_UNPAID)
                .apply("create_time <= DATE_SUB(CURRENT_TIMESTAMP, INTERVAL 1 MINUTE)")
                .orderByAsc("create_time", "id")
                .last("limit " + BATCH_SIZE)
                .list();
        if (orders.isEmpty()) {
            return;
        }
        log.info("定时关单兜底：扫描到 {} 笔超时未支付订单", orders.size());
        int closed = 0;
        for (VoucherOrder order : orders) {
            try {
                if (voucherOrderService.closeTimeoutOrder(order)) {
                    closed++;
                }
            } catch (Exception e) {
                log.error("关单失败，orderId: {}", order.getId(), e);
            }
        }
        log.info("定时关单兜底完成：成功关闭 {} / {} 笔", closed, orders.size());
    }

}
