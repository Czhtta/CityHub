package com.hmdp.listener;

import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.hmdp.service.IVoucherOrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQTransactionListener;
import org.apache.rocketmq.spring.core.RocketMQLocalTransactionListener;
import org.apache.rocketmq.spring.core.RocketMQLocalTransactionState;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
@RequiredArgsConstructor
@Slf4j
@RocketMQTransactionListener
public class SeckillTransactionListener implements RocketMQLocalTransactionListener {

    private final IVoucherOrderService voucherOrderService;

    @Override
    public RocketMQLocalTransactionState executeLocalTransaction(Message message, Object arg) {
        return decide(message, false);
    }

    @Override
    public RocketMQLocalTransactionState checkLocalTransaction(Message message) {
        return decide(message, true);
    }

    private RocketMQLocalTransactionState decide(Message<?> message, boolean checkOnly) {
        try {
            Object payload = message.getPayload();
            String json;
            if (payload instanceof byte[]) {
                json = new String((byte[]) payload, StandardCharsets.UTF_8);
            } else if (payload instanceof String) {
                json = (String) payload;
            } else {
                throw new IllegalArgumentException("不支持的秒杀事务消息格式");
            }
            JSONObject event = JSONUtil.parseObj(json);
            long result = voucherOrderService.reserveVoucher(
                    positiveId(event, "id"), positiveId(event, "userId"), positiveId(event, "voucherId"), checkOnly);
            if (result == 0) {
                return RocketMQLocalTransactionState.COMMIT;
            }
            if (result == -2 || result == -1 || result == 1 || result == 2) {
                return RocketMQLocalTransactionState.ROLLBACK;
            }
            log.warn("秒杀事务结果未知，checkOnly: {}, result: {}", checkOnly, result);
        } catch (Exception e) {
            log.warn("无法确认秒杀事务结果，checkOnly: {}", checkOnly, e);
        }
        return RocketMQLocalTransactionState.UNKNOWN;
    }

    private long positiveId(JSONObject event, String key) {
        Object value = event.get(key);
        if (value == null || !value.toString().matches("[1-9][0-9]*")) {
            throw new IllegalArgumentException("秒杀事务 ID 必须为正整数: " + key);
        }
        return Long.parseLong(value.toString());
    }
}
