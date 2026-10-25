package com.hmdp.service.impl;

import com.hmdp.entity.OrderRequest;
import com.hmdp.mapper.OrderRequestMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;

@Service
@RequiredArgsConstructor
public class OrderRequestService {
    private final OrderRequestMapper requests;

    @Transactional(propagation = Propagation.MANDATORY)
    public OrderRequest lock(Long orderId, Long userId, Long voucherId) {
        requests.ensureRequest(orderId, userId, voucherId);
        OrderRequest request = requests.lock(orderId);
        if (request == null || !Objects.equals(userId, request.getUserId())
                || !Objects.equals(voucherId, request.getVoucherId())) {
            throw new IllegalStateException("请求身份不匹配，orderId: " + orderId);
        }
        return request;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void finish(Long orderId, String state, String reason, boolean release) {
        if (requests.finish(orderId, state, reason) != 1) {
            throw new IllegalStateException("请求结果保存失败，orderId: " + orderId);
        }
        if (release && requests.scheduleRelease(orderId) != 1) {
            throw new IllegalStateException("释放待办保存失败，orderId: " + orderId);
        }
    }

    @Transactional
    public void rejectBeforeReservation(Long orderId, Long userId, Long voucherId, long result) {
        String reason = rejectionReason(result);
        OrderRequest request = lock(orderId, userId, voucherId);
        if ("CREATED".equals(request.getState())) {
            throw new IllegalStateException("预占拒绝与已创建订单冲突，orderId: " + orderId);
        }
        if ("PROCESSING".equals(request.getState())) finish(orderId, "REJECTED", reason, false);
    }

    public static String rejectionReason(long result) {
        return switch ((int) result) {
            case 1 -> "库存不足";
            case 2 -> "不能重复下单";
            case -1 -> "秒杀已结束或不存在";
            case -2 -> "预占已终止，请重试";
            default -> throw new IllegalArgumentException("未知拒绝结果: " + result);
        };
    }
}
