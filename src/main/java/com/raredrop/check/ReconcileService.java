package com.raredrop.check;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.raredrop.collection.Collection;
import com.raredrop.collection.CollectionMapper;
import com.raredrop.common.BizException;
import com.raredrop.common.RedisKeys;
import com.raredrop.inventory.FlowType;
import com.raredrop.inventory.InventoryFlow;
import com.raredrop.inventory.InventoryFlowMapper;
import com.raredrop.inventory.RedisInventory;
import com.raredrop.order.OrderStatus;
import com.raredrop.order.TradeOrder;
import com.raredrop.order.TradeOrderMapper;
import com.raredrop.trade.OrderMessage;
import com.raredrop.trade.Topics;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 逐单对账（spec §6）：Redis flow 与 DB 流水 / 订单逐个订单比对，能自动修的修，修不了的登记 MANUAL。
 * <p>
 * 为什么要逐单而不只看总数：一单超卖（Redis 扣了、DB 没扣）加一单少卖（DB 扣了、Redis 没扣）在总数上正好抵消，
 * stock + Σqty 依然等于 total_supply，只有逐单比对才看得出来（I3）。总数校验只是额外一道。
 * <p>
 * 在途保护：只处理早于 now - grace 的流水；先 HSCAN Redis、后读 DB（DB 在一个只读事务里读，拿到一致快照）。
 * tx-mq 下 Redis 扣减总是先于 DB 落库，所以早于 cutoff 落库的 DB 流水，其 Redis 扣减一定已在扫描结果里。
 */
@Slf4j
@Service
public class ReconcileService {
    static final int BATCH = 1000;
    static final String REDIS_ONLY = "REDIS_ONLY", DB_ONLY = "DB_ONLY", RESTORE_MISSING = "RESTORE_MISSING",
            TOTAL_MISMATCH = "TOTAL_MISMATCH", FIXED = "FIXED", MANUAL = "MANUAL", OPEN = "OPEN";

    public record ReconcileReport(long collectionId, int redisOnly, int dbOnly, int restoreMissing, int totalMismatch,
                                  int fixed) {}

    /** Redis 扣减流水 {@code userId|qty|ms}。 */
    private record RedisDecrease(long userId, int qty, long ms) {}

    private record DbSnapshot(Collection collection, Map<Long, InventoryFlow> decrease,
                              Map<Long, InventoryFlow> increase, Map<Long, TradeOrder> orders) {}

    private final StringRedisTemplate redis;
    private final RedisInventory inventory;
    private final CollectionMapper collectionMapper;
    private final TradeOrderMapper orderMapper;
    private final InventoryFlowMapper flowMapper;
    private final CheckRecordMapper checkMapper;
    private final RocketMQTemplate mq;
    private final ObjectMapper json;
    private final TransactionTemplate snapshotTx;
    private final Duration grace;

    public ReconcileService(StringRedisTemplate redis, RedisInventory inventory, CollectionMapper collectionMapper,
                            TradeOrderMapper orderMapper, InventoryFlowMapper flowMapper, CheckRecordMapper checkMapper,
                            RocketMQTemplate mq, ObjectMapper json, PlatformTransactionManager txManager,
                            @Value("${raredrop.check.grace:60s}") Duration grace) {
        this.redis = redis;
        this.inventory = inventory;
        this.collectionMapper = collectionMapper;
        this.orderMapper = orderMapper;
        this.flowMapper = flowMapper;
        this.checkMapper = checkMapper;
        this.mq = mq;
        this.json = json;
        this.snapshotTx = new TransactionTemplate(txManager);
        this.snapshotTx.setReadOnly(true);
        this.grace = grace;
    }

    public ReconcileReport reconcile(long cid) {
        return reconcile(cid, grace);
    }

    ReconcileReport reconcile(long cid, Duration grace) {
        long cutoffMs = System.currentTimeMillis() - grace.toMillis();
        // DB 时间只到秒：cutoff 向下取整，扫描开始后才写入的流水不会被当成"旧的"
        LocalDateTime cutoff = LocalDateTime.ofInstant(Instant.ofEpochMilli(cutoffMs), ZoneId.systemDefault())
                .truncatedTo(ChronoUnit.SECONDS);
        Map<Long, RedisDecrease> rDec = new HashMap<>();
        Set<Long> rInc = new HashSet<>();
        scanRedis(cid, rDec, rInc);
        DbSnapshot db = snapshotTx.execute(s -> loadDb(cid));
        if (db.collection() == null) throw new BizException("藏品不存在");

        int redisOnly = 0, dbOnly = 0, restoreMissing = 0, totalMismatch = 0, fixed = 0;
        for (Map.Entry<Long, RedisDecrease> e : rDec.entrySet()) {
            long id = e.getKey();
            RedisDecrease d = e.getValue();
            if (rInc.contains(id) || d.ms() >= cutoffMs) continue;
            if (db.decrease().containsKey(id)) {
                InventoryFlow inc = db.increase().get(id);
                if (inc == null || !inc.getCreateTime().isBefore(cutoff)) continue; // 一致，或关单回补在途
                restoreMissing++;
                if (fix(cid, id, RESTORE_MISSING, "restored", () -> {
                    if (inventory.restore(cid, id) == 0) throw new IllegalStateException("no DECREASE in Redis");
                })) fixed++;
                continue;
            }
            redisOnly++;
            TradeOrder o = db.orders().get(id);
            if (o != null) { // 典型是 FAILED：DB 条件扣减失败，Redis 与 DB 库存已不一致（ADR-003），不回补 Redis
                record(cid, id, REDIS_ONLY, MANUAL, "Redis reserved but order is " + o.getStatus() + " without DB DECREASE");
                continue;
            }
            OrderMessage m = new OrderMessage(id, d.userId(), cid, d.qty(), db.collection().getPrice() * d.qty());
            if (fix(cid, id, REDIS_ONLY, "redelivered", () -> redeliver(m))) fixed++;
        }

        for (Map.Entry<Long, InventoryFlow> e : db.decrease().entrySet()) {
            long id = e.getKey();
            if (db.increase().containsKey(id) || !e.getValue().getCreateTime().isBefore(cutoff)) continue;
            if (rDec.containsKey(id) && !rInc.contains(id)) continue;
            dbOnly++;
            record(cid, id, DB_ONLY, MANUAL, rDec.containsKey(id)
                    ? "Redis restored but DB not; pause sale and rebuild Redis from DB"
                    : "no DECREASE in Redis; pause sale and rebuild Redis from DB");
        }

        Collection c = db.collection();
        int held = 0;
        for (TradeOrder o : db.orders().values()) {
            String s = o.getStatus();
            long id = o.getId();
            if (OrderStatus.WAIT_PAY.equals(s) || OrderStatus.PAID.equals(s)) held += o.getQty();
            // 关单在途：已 CLOSED 但 CloseConsumer 还没回补 DB（I1 允许的短暂不等），库存仍算被占用
            else if (OrderStatus.CLOSED.equals(s) && db.decrease().containsKey(id) && !db.increase().containsKey(id)
                    && !o.getUpdateTime().isBefore(cutoff)) held += o.getQty();
        }
        if (c.getStock() + held != c.getTotalSupply()) {
            totalMismatch++;
            // check_record 的唯一键是 (order_id, diff_type)：用 -cid 代替 0，否则全库只能有一条 TOTAL_MISMATCH
            record(cid, -cid, TOTAL_MISMATCH, MANUAL,
                    "stock " + c.getStock() + " + valid qty " + held + " != total_supply " + c.getTotalSupply());
        }
        ReconcileReport r = new ReconcileReport(cid, redisOnly, dbOnly, restoreMissing, totalMismatch, fixed);
        if (redisOnly + dbOnly + restoreMissing + totalMismatch > 0) log.warn("reconcile {}", r);
        return r;
    }

    private void scanRedis(long cid, Map<Long, RedisDecrease> dec, Set<Long> inc) {
        ScanOptions opts = ScanOptions.scanOptions().count(BATCH).build();
        try (Cursor<Map.Entry<Object, Object>> cur = redis.opsForHash().scan(RedisKeys.flow(cid), opts)) {
            while (cur.hasNext()) {
                Map.Entry<Object, Object> e = cur.next();
                String f = e.getKey().toString();
                if (f.startsWith("DECREASE_")) {
                    String[] p = e.getValue().toString().split("\\|");
                    dec.put(Long.parseLong(f.substring(9)),
                            new RedisDecrease(Long.parseLong(p[0]), Integer.parseInt(p[1]), Long.parseLong(p[2])));
                } else if (f.startsWith("INCREASE_")) {
                    inc.add(Long.parseLong(f.substring(9)));
                }
            }
        }
    }

    private DbSnapshot loadDb(long cid) {
        Map<Long, TradeOrder> orders = new HashMap<>();
        long last = 0;
        while (true) { // 游标分页，走 idx_collection(collection_id, id)
            List<TradeOrder> page = orderMapper.selectList(new LambdaQueryWrapper<TradeOrder>()
                    .select(TradeOrder::getId, TradeOrder::getQty, TradeOrder::getStatus, TradeOrder::getUpdateTime)
                    .eq(TradeOrder::getCollectionId, cid).gt(TradeOrder::getId, last)
                    .orderByAsc(TradeOrder::getId).last("LIMIT " + BATCH));
            page.forEach(o -> orders.put(o.getId(), o));
            if (page.size() < BATCH) break;
            last = page.get(page.size() - 1).getId();
        }
        return new DbSnapshot(collectionMapper.selectById(cid), flows(cid, FlowType.DECREASE),
                flows(cid, FlowType.INCREASE), orders);
    }

    /** 按 op_type 分开查，走 idx_collection_op(collection_id, op_type, id)。 */
    private Map<Long, InventoryFlow> flows(long cid, String type) {
        Map<Long, InventoryFlow> m = new HashMap<>();
        long last = 0;
        while (true) {
            List<InventoryFlow> page = flowMapper.selectList(new LambdaQueryWrapper<InventoryFlow>()
                    .select(InventoryFlow::getId, InventoryFlow::getOrderId, InventoryFlow::getCreateTime)
                    .eq(InventoryFlow::getCollectionId, cid).eq(InventoryFlow::getOpType, type)
                    .gt(InventoryFlow::getId, last).orderByAsc(InventoryFlow::getId).last("LIMIT " + BATCH));
            page.forEach(f -> m.put(f.getOrderId(), f));
            if (page.size() < BATCH) return m;
            last = page.get(page.size() - 1).getId();
        }
    }

    /** 普通消息重投落库：消费端靠流水唯一键幂等，原消息迟到也不会重复建单。 */
    private void redeliver(OrderMessage m) throws Exception {
        mq.syncSend(Topics.ORDER_CREATE, MessageBuilder.withPayload(json.writeValueAsString(m)).build());
    }

    private interface Action { void run() throws Exception; }

    /** 执行修复：成功登记 FIXED，失败登记 OPEN（下一轮对账重试）。 */
    private boolean fix(long cid, long orderId, String type, String detail, Action action) {
        try {
            action.run();
            record(cid, orderId, type, FIXED, detail);
            return true;
        } catch (Exception e) {
            log.error("[ALERT] reconcile fix {} for order {} failed", type, orderId, e);
            record(cid, orderId, type, OPEN, "fix failed: " + e.getMessage());
            return false;
        }
    }

    /** 幂等登记：(order_id, diff_type) 已存在时只更新状态（例如上次 OPEN、这次修好了）。 */
    private void record(long cid, long orderId, String type, String status, String detail) {
        if (MANUAL.equals(status)) log.error("[ALERT] collection {} order {} {}: {}", cid, orderId, type, detail);
        else log.warn("collection {} order {} {} -> {}: {}", cid, orderId, type, status, detail);
        CheckRecord r = new CheckRecord().setCollectionId(cid).setOrderId(orderId).setDiffType(type)
                .setStatus(status).setDetail(detail);
        if (checkMapper.insertIgnore(r) == 0) {
            checkMapper.update(null, new LambdaUpdateWrapper<CheckRecord>()
                    .set(CheckRecord::getStatus, status).set(CheckRecord::getDetail, detail)
                    .eq(CheckRecord::getOrderId, orderId).eq(CheckRecord::getDiffType, type)
                    .ne(CheckRecord::getStatus, status));
        }
    }
}
