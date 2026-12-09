package com.raredrop;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.raredrop.collection.Collection;
import com.raredrop.collection.CollectionAdminService;
import com.raredrop.collection.CollectionForm;
import com.raredrop.collection.CollectionMapper;
import com.raredrop.common.RedisKeys;
import com.raredrop.inventory.FlowType;
import com.raredrop.inventory.InventoryFlow;
import com.raredrop.inventory.InventoryFlowMapper;
import com.raredrop.order.TradeOrder;
import com.raredrop.order.TradeOrderMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.LocalDateTime;
import java.util.*;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** 集成测试基类：连真实 MySQL / Redis / RocketMQ（见 CLAUDE.md）。每个测试用自己的新藏品，互不干扰。 */
@SpringBootTest
public abstract class IntegrationSupport {
    @Autowired protected CollectionAdminService adminService;
    @Autowired protected CollectionMapper collectionMapper;
    @Autowired protected TradeOrderMapper orderMapper;
    @Autowired protected InventoryFlowMapper flowMapper;
    @Autowired protected StringRedisTemplate redis;

    protected static final Random RND = new Random();

    protected long newCollection(int supply, int limit) {
        long id = adminService.create(new CollectionForm("test-" + UUID.randomUUID(), null, null, 100L, supply, limit,
                LocalDateTime.now().minusMinutes(1), LocalDateTime.now().plusHours(1)));
        adminService.preheat(id);
        return id;
    }

    protected long randomUser() { return 1_000_000L + RND.nextInt(1_000_000_000); }

    protected static void await(String what, int seconds, BooleanSupplier cond) throws InterruptedException {
        long deadline = System.currentTimeMillis() + seconds * 1000L;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(200);
        }
        throw new AssertionError("timed out waiting for: " + what);
    }

    protected List<TradeOrder> orders(long cid) {
        return orderMapper.selectList(new LambdaQueryWrapper<TradeOrder>().eq(TradeOrder::getCollectionId, cid));
    }

    protected Set<Long> dbValidDecrease(long cid) {
        List<InventoryFlow> flows = flowMapper.selectList(new LambdaQueryWrapper<InventoryFlow>()
                .eq(InventoryFlow::getCollectionId, cid));
        Set<Long> inc = flows.stream().filter(f -> FlowType.INCREASE.equals(f.getOpType()))
                .map(InventoryFlow::getOrderId).collect(Collectors.toSet());
        return flows.stream().filter(f -> FlowType.DECREASE.equals(f.getOpType()))
                .map(InventoryFlow::getOrderId).filter(o -> !inc.contains(o)).collect(Collectors.toSet());
    }

    protected Set<Long> redisValidDecrease(long cid) {
        Set<String> fields = redis.opsForHash().keys(RedisKeys.flow(cid)).stream().map(Object::toString)
                .collect(Collectors.toSet());
        return fields.stream().filter(f -> f.startsWith("DECREASE_"))
                .map(f -> f.substring("DECREASE_".length()))
                .filter(id -> !fields.contains("INCREASE_" + id))
                .map(Long::parseLong).collect(Collectors.toSet());
    }

    protected int redisStock(long cid) { return Integer.parseInt(redis.opsForValue().get(RedisKeys.stock(cid))); }

    protected Collection collection(long cid) { return collectionMapper.selectById(cid); }

    /** spec §0：I1 DB 守恒、I2 两边剩余库存相等、I3 流水逐单相等、I4 不超限购。 */
    protected void assertInvariants(long cid) {
        Collection c = collection(cid);
        List<TradeOrder> os = orders(cid);
        int validQty = os.stream().filter(o -> Set.of("WAIT_PAY", "PAID").contains(o.getStatus()))
                .mapToInt(TradeOrder::getQty).sum();
        assertThat(c.getStock()).as("I1 DB stock >= 0").isGreaterThanOrEqualTo(0);
        assertThat(c.getStock() + validQty).as("I1 stock + valid qty == supply").isEqualTo(c.getTotalSupply());
        assertThat(redisStock(cid)).as("I2 Redis stock == DB stock").isEqualTo(c.getStock());
        assertThat(redisValidDecrease(cid)).as("I3 Redis flow == DB flow, order by order").isEqualTo(dbValidDecrease(cid));
        Map<Long, Integer> perUser = os.stream().filter(o -> Set.of("WAIT_PAY", "PAID").contains(o.getStatus()))
                .collect(Collectors.groupingBy(TradeOrder::getUserId, Collectors.summingInt(TradeOrder::getQty)));
        assertThat(perUser.values()).as("I4 per-user limit").allMatch(q -> q <= c.getLimitPerUser());
    }
}
