package com.raredrop.check;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.raredrop.IntegrationSupport;
import com.raredrop.trade.BuyRequest;
import com.raredrop.trade.TradeService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class SideVerifierTest extends IntegrationSupport {
    @Autowired SideVerifier verifier;
    @Autowired TradeService tradeService;
    @Autowired CheckRecordMapper checkMapper;

    private List<CheckRecord> pending(long orderId) {
        return checkMapper.selectList(new LambdaQueryWrapper<CheckRecord>()
                .eq(CheckRecord::getOrderId, orderId).eq(CheckRecord::getDiffType, "PENDING_VERIFY"));
    }

    @Test
    void missingOrderIsRecorded() throws Exception {
        long cid = newCollection(1, 1);
        long orderId = Long.MAX_VALUE - RND.nextInt(1_000_000_000); // 雪花 ID 不会到这个范围
        verifier.schedule(orderId, cid, Duration.ofMillis(100));
        await("PENDING_VERIFY recorded", 10, () -> pending(orderId).size() == 1);
        assertThat(pending(orderId).get(0).getStatus()).isEqualTo("OPEN");
    }

    @Test
    void persistedOrderIsNotRecorded() throws Exception {
        long cid = newCollection(1, 1);
        long id = Long.parseLong(tradeService.buy(randomUser(), new BuyRequest(cid, 1)).orderId());
        await("order persisted", 60, () -> orderMapper.selectById(id) != null);
        // 落库慢于 5s 时（如 MQ 重平衡），buy 自带的旁路验证会合理地登记一条；这里只验证落库之后的检查
        checkMapper.delete(new LambdaQueryWrapper<CheckRecord>().eq(CheckRecord::getOrderId, id));
        verifier.schedule(id, cid, Duration.ofMillis(100));
        Thread.sleep(1000);
        assertThat(pending(id)).isEmpty();
    }
}
