# RareDrop 规格说明（spec）

> 数字藏品限量发售交易系统。本文件是实现与验收的唯一依据：每个模块的"验收"小节都必须有自动化测试覆盖。
> 设计来源：作者的方案文档 v4（去掉校园语境）。取舍记录见 `docs/adr/`。

## 0. 业务约束（不变量）

- 藏品发行量固定 `total_supply`，定时开售 `[begin_time, end_time)`，每人限购 `limit_per_user` 份。
- **I1 不超卖**：任意时刻 DB `collection.stock >= 0`，且 `stock + Σ有效订单qty(WAIT_PAY|PAID) == total_supply`（回补在途时允许短暂不等）。
- **I2 不少卖**：活动结束且 MQ 无积压后，Redis 剩余库存 == DB 剩余库存。
- **I3 流水守恒**：Redis `flow` 中有效 DECREASE（无对应 INCREASE）的订单集合 == DB 中有效 DECREASE 的订单集合（逐单相等，不只是数量）。
- **I4 不超限购**：每个用户有效订单份数之和 <= `limit_per_user`。
- **I5 付了钱就有货，否则退款**：PAID 订单必有 DECREASE 流水；订单 CLOSED 后到达的支付必须退款。

## 1. 包结构（单体，按包分模块）

```
com.raredrop
├── common      Result、UserDTO、UserHolder、RedisIdWorker、RedisKeys、配置、拦截器、异常处理
│   ├── cache       TwoLevelCache、InvalidationBus（Pub/Sub）、SoldOutMarker
│   └── ratelimit   @RateLimit、RateLimitAspect、rate_limit.lua
├── user        登录（手机号验证码，验证码打日志）、角色 USER/ADMIN
├── collection  藏品 CRUD、上架预热、详情（走二级缓存）
├── trade       抢购编排 TradeService（三种模式）、TxDispatcher（事务消息监听）、OrderCreateConsumer
├── order       订单查询/取消、CloseService、关单相关消费者、TimeoutScanJob
├── pay         模拟支付、回调、退款
├── inventory   InventoryFlow、DB 侧扣减/回补、RedisInventory（buy.lua / restore.lua）
├── check       SideVerifier（旁路验证）、ReconcileService（逐单对账）、DLQ 告警、CheckRecord
└── perf        @Profile("perf") 造数接口
```

## 2. 表（`src/main/resources/db/schema.sql`，库名 `raredrop`）

| 表 | 关键列 | 索引 |
|---|---|---|
| `user` | id, phone, nick_name, role(USER/ADMIN) | UNIQUE(phone) |
| `collection` | id, name, cover, description, price(分), total_supply, stock, begin_time, end_time, limit_per_user, state(DRAFT/ON/OFF) | |
| `trade_order` | id(订单号,雪花), user_id, collection_id, qty, amount(分,价格快照), status, close_type, expire_at, pay_time, create_time, update_time | (user_id, create_time)；(status, expire_at) |
| `inventory_flow` | id, collection_id, order_id, op_type(DECREASE/INCREASE), qty, create_time | UNIQUE(order_id, op_type)；(collection_id, op_type) |
| `pay_order` | id, order_id, channel_trade_no, amount, status(PAID/REFUNDED), create_time | UNIQUE(channel_trade_no)；(order_id) |
| `check_record` | id, collection_id, order_id, diff_type, status(OPEN/FIXED/MANUAL), detail, create_time, update_time | UNIQUE(order_id, diff_type) |

- 订单状态：`WAIT_PAY → PAID`；`WAIT_PAY → CLOSED`；`FAILED`（DB 条件扣减失败）。CLOSED、FAILED、PAID 为终态。
- close_type：`USER_CANCEL`、`TIMEOUT`、`PAY_CHECK`（拉起支付时发现已超时）。
- check_record.diff_type：`REDIS_ONLY`、`DB_ONLY`、`RESTORE_MISSING`、`TOTAL_MISMATCH`（order_id=0）、`PENDING_VERIFY`（旁路验证）、`DLQ`（死信）。

## 3. Redis key（`{cid}` 为 hash tag，同一藏品同一 slot）

| key | 类型 | 内容 |
|---|---|---|
| `nft:{cid}:stock` | String | 剩余库存 |
| `nft:{cid}:meta` | Hash | begin、end（毫秒时间戳）、limit、state(ON/OFF) |
| `nft:{cid}:buyers` | Hash | userId → 已购份数 |
| `nft:{cid}:flow` | Hash | `DECREASE_<orderId>` / `INCREASE_<orderId>` / `ROLLBACK_<orderId>` → `userId|qty|ms` |
| `rd:order:<orderId>` | String | `userId|STATUS`，供前端轮询，TTL 30 分钟 |
| `rd:cache:collection:<cid>` | String | 藏品详情（逻辑过期 JSON） |
| `rd:rl:<dim>:<id>:<method>` | ZSet | 滑动窗口限流 |
| Pub/Sub 频道 `rd:invalidate` | | `detail:<cid>`、`soldout-clear:<cid>` |

## 4. 抢购（trade）

`POST /trade/buy {collectionId, qty}`（需登录）。`raredrop.trade.mode` 选择实现：

### 4.1 `tx-mq`（本方案，默认）
1. 限流（用户 / IP / 全局）→ 本地售罄标记命中则直接返回"已售罄"。
2. 订单号 = `RedisIdWorker.nextId("order")`；查藏品价格（走缓存）组装消息 `{orderId,userId,collectionId,qty,amount}`。
3. `sendMessageInTransaction("rd-order-create", msg, holder)`，消息头 `TX_TYPE=BUY`。
4. 本地事务 = `buy.lua`（KEYS: stock, meta, buyers, flow；ARGV: orderId, userId, qty, mode=reserve|check）：
   - 若 `ROLLBACK_<id>` 存在 → 返回 5；若 `DECREASE_<id>` 存在 → 返回 0（幂等）。
   - check 模式：上面都不满足时写入 `ROLLBACK_<id>` 封口并返回 5（防止回查回滚后迟到的本地执行留下孤立预扣）。
   - stock 不存在 → -1；`redis.call('TIME')` 不在 [begin,end) → 1 / 2；state≠ON → 2；
     buyers[uid]+qty > limit → 3；stock < qty → 4；**全部校验通过后**才 DECRBY / HINCRBY / HSET DECREASE。
   - 返回 0 → COMMIT；1~5、-1 → ROLLBACK；异常 → UNKNOWN。
5. 回查 = buy.lua check 模式。
6. 返回：COMMIT → `{orderId, status: PROCESSING}` 并写 `rd:order:<id>=uid|PROCESSING`，提交旁路验证；
   ROLLBACK → 失败原因（4 → 设置本地售罄标记）；发送异常 / UNKNOWN → `{orderId, PROCESSING}`（**结果不确定，不回滚**）。

### 4.2 `plain-mq`（对照组：普通消息 + 失败回滚，即常见写法）
buy.lua reserve → `syncSend("rd-order-create", msg)` → 发送抛异常则执行 `undo.lua` 删除 DECREASE、回补 stock / buyers。

### 4.3 `sync`（对照组：同步下单）
请求线程内一个 DB 事务：查用户已购份数 → `UPDATE collection SET stock=stock-qty WHERE id=? AND stock>=qty` → 插订单 + DECREASE 流水。不碰 Redis 库存。

### 4.4 落库消费者 `OrderCreateConsumer`（topic `rd-order-create`，group `rd-order-create-cg`）
一个 DB 事务：INSERT DECREASE 流水（唯一键冲突 → 已处理，直接 ack）→ 条件扣减 `stock>=qty` → INSERT trade_order(WAIT_PAY, expire_at=now+payTimeout)。
- 条件扣减影响 0 行：回滚事务，另起事务插入 FAILED 订单（INSERT IGNORE），告警，**不回补 Redis**。
- DB 异常：抛出，MQ 重试；重试耗尽进入 `%DLQ%rd-order-create-cg`，`DlqAlertConsumer` 记 `check_record(DLQ)` 并打 ERROR 日志。
- 提交后：更新 `rd:order:<id>`；发送定时消息 `rd-order-timeout`（投递时间 = expire_at，发送失败交给扫描兜底）。

### 验收
- 并发 N 用户抢 M 件：成功数 == M，I1、I3、I4 成立。
- 同一订单号重复投递：只有一条订单、一条流水，库存只扣一次。
- 回查：本地事务返回 UNKNOWN 后，Broker 回查能按流水 COMMIT；回查先于本地执行时，迟到的 Lua 返回 5 不扣库存。
- 未开售 / 已结束 / 超限购 / 售罄 各返回对应原因。

## 5. 订单、支付、关单

- `GET /trade/order/{id}`：先查 `rd:order:<id>`（userId 不符视为不存在），无标记再查 DB（`WHERE id=? AND user_id=?`）。
- `POST /trade/order/{id}/cancel`：CloseService.close(id, USER_CANCEL)，带 user 校验。
- `POST /pay/{orderId}`：订单属于当前用户且 WAIT_PAY；已过期 → close(PAY_CHECK) 并返回失败；否则模拟渠道直接调用回调。
- `POST /pay/callback {orderId, tradeNo, amount}`：INSERT pay_order（tradeNo 唯一，重复回调幂等）→ `UPDATE … SET status='PAID' WHERE id=? AND status='WAIT_PAY'`；
  影响 0 行且订单 CLOSED → pay_order 标为 REFUNDED（模拟原路退款）。
- **CloseService.close(orderId, type)**：事务消息 `rd-order-close`（头 `TX_TYPE=CLOSE`）；本地事务 = `UPDATE … SET status='CLOSED', close_type=? WHERE id=? AND status='WAIT_PAY' [AND expire_at<=NOW() 仅 TIMEOUT]`，1 行 COMMIT、0 行 ROLLBACK；回查 = 订单是否 CLOSED。
- **CloseConsumer**（group `rd-order-close-cg`）：DB 事务 INSERT INCREASE 流水（冲突则跳过 DB 部分）+ `stock+=qty`；然后 `restore.lua`（按订单号：有 DECREASE 且无 INCREASE 才 INCRBY / HINCRBY -qty / HSET INCREASE）；最后广播 `soldout-clear:<cid>`。
- **TimeoutConsumer**（`rd-order-timeout`）：close(id, TIMEOUT)。
- **TimeoutScanJob**：每 30s，Redisson `tryLock` 拿到才扫；`status='WAIT_PAY' AND expire_at<=NOW() AND id>lastId ORDER BY id LIMIT 500` 游标分页。

### 验收
- 支付与关单并发：只有一方成功；关单赢 → 支付退款。
- 重复关单 / 重复消费：库存只回补一次（DB 与 Redis）。
- 超时订单被扫描关闭；游标分页在边扫边关时不漏单（测试造 > 1 页的过期订单）。

## 6. 一致性兜底（check）

- **SideVerifier**：COMMIT 后延迟 `raredrop.check.side-verify-delay`（默认 5s）检查 DB 是否有该订单（任意状态）；没有 → `check_record(PENDING_VERIFY, OPEN)`。内存调度，尽力而为。
- **ReconcileService.reconcile(cid)**（`@Scheduled` + Redisson 锁 + `POST /admin/check/{cid}`）：HSCAN Redis flow，分批读 DB 流水与订单，逐单比对：
  - Redis 有效 DECREASE、DB 无该订单 → `REDIS_ONLY`：重新投递落库消息（普通消息，消费端幂等）→ FIXED。
  - DB 有效 DECREASE、Redis 无 → `DB_ONLY`：MANUAL（以 DB 为准重建，需暂停售卖）。
  - DB 有 INCREASE、Redis 无 → `RESTORE_MISSING`：执行 restore.lua → FIXED。
  - `stock + Σ有效qty ≠ total_supply` → `TOTAL_MISMATCH`：MANUAL。
  - 只处理创建时间早于 `now - grace`（默认 60s）的订单，避免误判在途消息。

### 验收
- 人为删除一条 DB 订单+流水 → 对账产生 REDIS_ONLY 并修复后 I3 成立。
- 人为删 Redis INCREASE 并改回库存 → RESTORE_MISSING 被修复。

## 7. 缓存、限流、热点

- 藏品详情 `GET /collection/{id}`：Caffeine（`cache.get(k, loader)` 同 key 合并加载，TTL 60s）→ Redis（逻辑过期 + Redisson/SETNX 互斥重建 + 空值缓存 + 随机 TTL）→ DB。
- 剩余库存 `GET /collection/{id}/stock` 只读 Redis，不进本地缓存。
- 更新藏品：先更新 DB → 删 Redis → 发布 `detail:<cid>`，各实例删本地缓存。
- 预热 `POST /admin/collection/{id}/preheat`：写 stock/meta、清 buyers/flow（仅 DRAFT→ON 时）、写详情缓存。
- `@RateLimit(dims={USER,IP,GLOBAL}, window, count…)`：rate_limit.lua，ZSet，score=Redis TIME 毫秒，member=唯一序号，`PEXPIRE` 略长于窗口；IP 只在 remoteAddr 属于 `raredrop.ratelimit.trusted-proxies` 时取 XFF 最右值；Redis 异常放行并打日志。
- SoldOutMarker：`ConcurrentHashMap<cid, 过期时间>`，TTL 5s，收到 `soldout-clear:<cid>` 删除。

## 8. 故障注入（`raredrop.fault.*`，默认全 0，仅测试/压测打开）

- `send-timeout-rate`：消息已真正发出后，按概率抛出 `MessagingException("injected timeout")`。plain-mq 会据此回滚 Redis；tx-mq 视为结果不确定。
- `lost-commit-rate`：tx-mq 本地事务 Lua 成功后按概率返回 UNKNOWN（模拟提交确认丢失 / 进程在提交前挂掉），由回查决定。
- `crash-after-reserve-rate`：plain-mq 在 Lua 成功后按概率直接返回、不发消息（模拟发送前进程崩溃）。

## 9. 部署与压测

- `deploy/docker-compose.yml`：mysql:8.4（3307）、redis:7.4-alpine（6380，AOF）、rocketmq 5.3.1 namesrv(9876)+broker(10911)、app1、app2、nginx(8088)。
  `BROKER_IP` 默认 127.0.0.1（宿主机跑测试），压测时设为 `rmqbroker`（全容器网络）。
- `perf/`：JMeter 计划 + 造数脚本 + 结果汇总；原始结果提交到 `perf/results/`。
- 口径：M3 Pro 12C / 18GB，Docker Desktop 分配 12C/8GB，压测机与服务同机；压的是 `POST /trade/buy`。
