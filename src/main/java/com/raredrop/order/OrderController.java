package com.raredrop.order;

import com.raredrop.common.BizException;
import com.raredrop.common.RedisKeys;
import com.raredrop.common.Result;
import com.raredrop.common.UserHolder;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.LinkedHashMap;
import java.util.Map;

@RestController
@RequestMapping("/trade/order")
@RequiredArgsConstructor
public class OrderController {
    private final OrderStatusMarker marker;
    private final TradeOrderMapper orderMapper;
    private final CloseService closeService;
    private final StringRedisTemplate redis;

    /** 前端轮询：先查 Redis 状态标记，不查库；标记过期了再按 id + user_id 查 DB。别人的订单号一律当不存在。 */
    @GetMapping("/{id}")
    public Result get(@PathVariable("id") long id) {
        long uid = UserHolder.getUser().getId();
        OrderStatusMarker.Mark mk = marker.get(id);
        if (mk != null) {
            if (mk.userId() != uid) throw new BizException("订单不存在");
            String status = mk.status();
            if (OrderStatus.PROCESSING.equals(status)
                    && Boolean.TRUE.equals(redis.opsForHash().hasKey(RedisKeys.flow(mk.collectionId()), "ROLLBACK_" + id))) {
                status = OrderStatus.FAILED;
            }
            return Result.ok(Map.of("orderId", String.valueOf(id), "status", status));
        }
        TradeOrder o = orderMapper.selectById(id);
        if (o == null || o.getUserId() != uid) throw new BizException("订单不存在或仍在处理中");
        Map<String, Object> vo = new LinkedHashMap<>();
        vo.put("orderId", String.valueOf(id));
        vo.put("status", o.getStatus());
        vo.put("collectionId", o.getCollectionId());
        vo.put("qty", o.getQty());
        vo.put("amount", o.getAmount());
        vo.put("expireAt", o.getExpireAt());
        return Result.ok(vo);
    }

    @PostMapping("/{id}/cancel")
    public Result cancel(@PathVariable("id") long id) {
        boolean closed = closeService.close(id, OrderStatus.CLOSE_USER_CANCEL, UserHolder.getUser().getId());
        return closed ? Result.ok() : Result.fail("订单当前状态不可取消");
    }
}
