<div align="center">
  <h1>CityHub - 本地生活服务平台</h1>
  <p>类"大众点评"本地生活服务平台 · 面向高并发秒杀场景的缓存与消息队列深度优化实践</p>
  <p>
    <img src="https://img.shields.io/badge/Spring%20Boot-3.2-green" alt="Spring Boot">
    <img src="https://img.shields.io/badge/MySQL-8-blue" alt="MySQL">
    <img src="https://img.shields.io/badge/Redis-7-red" alt="Redis">
    <img src="https://img.shields.io/badge/MyBatis--Plus-3.5-orange" alt="MyBatis-Plus">
    <img src="https://img.shields.io/badge/RocketMQ-5.1-brightgreen" alt="RocketMQ">
    <img src="https://img.shields.io/badge/Redisson-3.13-purple" alt="Redisson">
    <img src="https://img.shields.io/badge/License-MIT-yellow" alt="License">
  </p>
</div>

---

## 目录

- [项目简介](#项目简介)
- [技术栈](#技术栈)
- [功能特性](#功能特性)
- [快速开始](#快速开始)
- [项目结构](#项目结构)
- [核心设计](#核心设计)
- [性能与稳定性](#性能与稳定性)
- [实现状态清单](#实现状态清单)
- [后续计划](#后续计划)
- [License](#license)

---

## 项目简介

本仓库基于 [J53616/CityHub](https://github.com/J53616/CityHub) 的 `a236bda` 逐步改造，保留上游历史与 MIT 许可。当前已修复消费者的数据库事务、同订单消息幂等，并增加有效订单唯一约束；对账已改为只读差异观察，Redis 预占及释放已绑定订单号，创建消息通过 RocketMQ 事务消息与 Redis 预占结果回查协调。已增加持久化请求终态、归属校验查询和数据库释放待办；长期在途请求恢复与安全清理仍待实现。

CityHub 是一个类"大众点评"的本地生活服务平台，提供商家信息查询、优惠券秒杀、推广信息、用户互动（点赞 / 关注 / 签到 / 附近商户）等能力。

项目的重点不在于业务功能本身，而在于 **高并发秒杀场景下，如何把单体系统从"能用"优化到"抗压"**。围绕秒杀链路的性能瓶颈，基于 **缓存架构 + 消息队列** 进行了深度优化，解决了超卖、缓存穿透 / 击穿、数据一致性等核心问题。

### 秒杀链路优化演进

| 阶段 | 方案 | 问题 |
|---|---|---|
| 1.0 | 数据库悲观锁（`select ... for update`） | 请求串行化，性能极差，连接池瞬间被打满 |
| 2.0 | 数据库乐观锁（`update ... where stock > 0`） | 解决超卖，但 DB 扛不住高并发；"一人一单"在集群下失效 |
| 3.0 | **Redis + Lua 原子扣减 + RocketMQ 异步落库（最终方案）** | 毫秒级 Redis 操作完成资格校验与扣减，MQ 削峰异步写库 |

---

## 技术栈

| 组件 | 版本 | 用途 |
|---|---|---|
| Spring Boot | 3.2.5 | 应用框架（JDK 17+） |
| MySQL | 8.x | 业务数据存储 |
| Redis | 6+ / 7 | 缓存、秒杀库存、限流、GEO（附近店铺）、BitMap（签到） |
| Lua | - | 秒杀库存扣减、滑动窗口限流的原子脚本 |
| MyBatis-Plus | 3.5.5 | ORM，简化 CRUD 与分页 |
| RocketMQ | 4.x / 5.x（starter 2.3.3） | 秒杀下单异步解耦、延迟消息 |
| Redisson | 3.13.6 | 分布式锁客户端（已配置，作为后续需串行化场景的接入点；当前无调用点） |

---

## 功能特性

### 业务功能

- 商家信息查询 / 新增 / 更新，按类型、按名称、按地理位置（GEO 5km 内）查询
- 优惠券秒杀（核心），支持一人一单、不超卖。⚠️ **秒杀开始/结束时间暂未在下单链路校验**（`tb_seckill_voucher` 已存 `begin_time` / `end_time` 字段但未参与判断），活动时间需由运营控制上架时机
- 推广博客：发布 / 点赞（ZSet 按时间排序，支持查询最近点赞的 5 位用户）/ 关注 / 好友 Feed 流（推模式）
- 用户体系：短信验证码登录、Token 自动续期（每次请求刷新 30 分钟 TTL）、签到（BitMap）

### 高并发优化亮点

| 亮点 | 方案 | 代码位置 |
|---|---|---|
| 不超卖 + 一人一单 | Redis + Lua 原子脚本 | `seckill.lua` |
| 下单异步削峰 | RocketMQ 事务消息，确认预占后异步落库 | `VoucherOrderServiceImpl`、`SeckillTransactionListener`、`SeckillVoucherListener` |
| 缓存击穿 | 逻辑过期 + 互斥锁 + 线程池异步重建 | `CacheClient#queryWithLogicalExpire` |
| 缓存穿透 | 缓存空值 + 短 TTL | `CacheClient#queryWithPassThrough` |
| 接口限流 | 滑动窗口（注解 + AOP + Lua），支持全局 / IP / 用户维度 | `RateLimitAspect`、`rateLimit.lua` |
| 超时关单 | RocketMQ 延迟消息精准触发 + Spring Task 定时扫描兜底，乐观锁释放库存 | `OrderTimeoutListener`、`OrderTimeoutTask` |
| 数据一致性对账 | 定时只读比对 Redis 与 DB，差异需结合在途处理复核 | `StockReconcileTask` |
| 缓存删除补偿 | 删缓存失败发 RocketMQ 重试 + 物理 TTL 兜底 | `ShopServiceImpl#update`、`CacheDeleteListener` |
| 支付回调 | 乐观锁状态流转，与超时关单并发互斥 | `VoucherOrderServiceImpl#payCallback` |
| 全局唯一 ID | 时间戳 + 自增序列号（64 位） | `RedisIdWorker` |
| 分布式锁 | 曾用自研 SETNX 锁 → Redisson；**秒杀链路已改为 Lua 原子方案，不再需要锁** | `RedissonConfig`（接入点保留，当前无调用点） |

---

## 快速开始

### 环境要求

| 组件 | 版本 | 说明 |
|---|---|---|
| JDK | 17+（仓库用 21 验证） | Lombok 需 ≥ 1.18.30 才支持 JDK 21 |
| Maven | 3.x | 可直接使用 IDEA 内置 Maven |
| MySQL | 8.x | 库名 `dingping`，脚本见 `src/main/resources/db/hmdp.sql` |
| Redis | 6+ | 若设了密码，需同步到配置 |
| RocketMQ | 4.x / 5.x | NameServer `127.0.0.1:9876` |

### 启动步骤

1. 启动 RocketMQ NameServer + Broker（端口 9876 / 10911）。
2. 启动 MySQL、Redis。
3. 新建空库可执行 `src/main/resources/db/hmdp.sql`。已有数据库按已完成版本依次执行 `src/main/resources/db/migrations/V1__active_order_uniqueness.sql` 和 `V2__order_request_result.sql`（已执行过的不要重复执行），先检查重复有效订单；不要用含 `DROP TABLE` 的初始化脚本升级旧库。迁移发现重复有效订单会失败，需人工核查，不自动删除历史记录。
4. 修改 `src/main/resources/application.yaml` 中的数据库 / Redis / RocketMQ 连接信息。
5. 运行 `com.hmdp.HmDianPingApplication`，访问 `http://localhost:8081`。

启用 Topic 消息类型校验的 RocketMQ 5.x Broker 需将 `seckill-order-topic` 配置为 `TRANSACTION`，例如使用 `mqadmin updateTopic -n 127.0.0.1:9876 -c <集群名> -t seckill-order-topic -a +message.type=TRANSACTION`。生产者组 `seckill-order-producer` 的所有实例必须使用同一套回查逻辑、共享 Redis；升级前按下文要求排空旧版请求和消息，执行 V2 新表迁移后再启动新版；不要混跑同步释放旧版和待办释放新版。

---

## 项目结构

```
src/main/java/com/hmdp/
├── annotation/        # 自定义注解（@RateLimit）
├── aspect/            # AOP 切面（RateLimitAspect 滑动窗口限流）
├── config/            # 配置类（Mvc / MyBatis / Redisson / 全局异常）
├── controller/        # Web 层（Shop / Voucher / VoucherOrder / User / Blog ...）
├── dto/               # 传输对象（Result / UserDTO ...）
├── entity/            # 实体（Shop / Voucher / VoucherOrder / SeckillVoucher ...）
├── enums/             # 枚举（LimitType 限流维度）
├── exception/         # 业务异常（RateLimitException）
├── interceptor/       # 拦截器（登录校验 / Token 刷新）
├── job/               # 定时任务（OrderTimeoutTask 关单 / StockReconcileTask 对账）
├── listener/          # MQ 消费者（SeckillVoucherListener 秒杀订单落库）
├── mapper/            # MyBatis-Plus Mapper
├── service/           # 业务接口 + 实现
├── utils/             # 工具类（CacheClient / RedisIdWorker / RedisConstants / UserHolder ...）
└── resources/
    ├── db/hmdp.sql    # 数据库脚本
    ├── seckill.lua    # 秒杀原子扣减脚本
    ├── rateLimit.lua  # 滑动窗口限流脚本
    └── application.yaml
```

---

## 核心设计

### 1. 秒杀：Redis + Lua 原子扣减 + RocketMQ 异步落库

秒杀链路为“发送半消息 → 本地事务 Lua 判断资格并记录结果 → 提交消息 → 消费者异步落库”。下例只展示首次成功预占的核心写入；完整脚本还包含历史结果读取、拒绝记录和回查封口：

```lua
-- seckill.lua：原子执行，天然避免并发竞态
local stock  = tonumber(redis.call('get', stockKey))     -- 库存判断
if (stock == nil) then return -1 end                     -- Key 不存在：券未预热或已清理
if (stock <= 0) then return 1 end                        -- 售罄
if (redis.call('sismember', orderKey, userId) == 1) then -- 一人一单
    return 2
end
redis.call('incrby', stockKey, -1)                       -- 扣库存
redis.call('sadd', orderKey, userId)                     -- 记录用户
redis.call('hset', reservationKey, userId, orderId)      -- 保存当前预占归属
redis.call('set', transactionKey, voucherId .. ':' .. userId .. ':0') -- 保留事务结果
return 0
```

- **库存**：`seckill:stock:{voucherId}`（String）；**已购用户**：`seckill:order:{voucherId}`（Set）；**预占归属**：`seckill:reservation:{voucherId}`（Hash，`userId → orderId`）；**事务结果**：`seckill:transaction:{orderId}`（String，`voucherId:userId:result`）；**释放凭据**：`seckill:released:{orderId}`（String，`voucherId:userId`）。
- Lua 原子执行资格校验、扣减、记录归属和事务结果，**无需分布式锁**。同订单重复执行只返回历史结果，不重新扣减；订单号按字符串比较，避免 Lua 大整数精度丢失。空结果或 Redis 异常返回事务 `UNKNOWN`，等待 Broker 回查。
- 释放时核对当前订单号；重复释放不增加库存，旧订单不能释放同一用户的新预占。缺少归属、归属不匹配或库存异常时停止释放并报错，不猜测或重建库存。
- **升级边界**：不能混跑新旧释放逻辑。升级前停止接单，用旧版处理完在途消息和未支付订单，再切换版本；保留已支付用户的旧 Set 标记。旧数据没有订单归属时，新版不会自动补写或释放，需离线核查；不要清空旧 Set 恢复资格。
- 预占确认后提交 RocketMQ 创建消息，不设置投递延迟，返回订单号；消费者异步落库。发送异常或事务结果未知时，不直接释放库存，接口返回 `success=false`、`data=原订单号` 和“结果待确认，勿重复提交”。这不是确定拒绝，客户端需保留订单号，通过 `GET /voucher-order/result/{id}` 查询。明确拒绝也返回原订单号。现有下单响应仍为数字 ID，浏览器需无损解析长整数；新增查询响应中的 `orderId` 为字符串。

### 2. 消息可靠性：幂等、丢失、最终一致

- **落库事务**：订单插入与 `stock > 0` 条件扣库存由同一个 MySQL 事务提交；扣减失败会回滚订单。
- **幂等与终态**：消费者锁定 `tb_order_request` 中的请求行，订单插入、DB 扣库存及 `CREATED` 一起提交。已终态请求不重复执行业务。有效订单冲突、DB 库存不足形成 `REJECTED` 和释放待办；身份冲突、数据库异常仍抛出供 MQ 重试。唯一键冲突后的检查使用当前读，避免并发提交后读到旧快照。
- **旧数据边界**：新事务不会修复历史“已插订单但未扣库存”的数据；升级已有数据库前需要核查这类记录。
- **有效订单防重**：数据库唯一键约束同一用户、同一券只能有一张未取消订单。状态 `4` 的订单释放资格，允许保留多次取消记录；其他现有状态（含已核销、退款中、已退款）继续占用资格，退款后重买规则尚未实现。
- **事务回查**：只读取订单对应的 Redis 预占结果，不以业务订单尚未落库判失败。结果 `0` 提交，`1` 库存不足、`2` 重复购买、`-1` 券未初始化均回滚；尚无结果时通过同一 Lua 原子写入 `-2` 终止标记再回滚，阻止迟到的执行继续扣库存。Redis 异常或结果损坏返回 `UNKNOWN`。
- **结果保留**：关单释放只清理当前预占，保留事务结果；取消后重买也不改变旧订单的回查结论。事务结果和释放凭据暂不设 TTL，会持续占用 Redis 内存；在 Broker 保留窗口和安全清理方案完成前，不可删除或淘汰这些键。
- **恢复边界**：Redis 数据丢失、键淘汰、Broker 回查次数或保留期耗尽仍可能留下差异；仅靠事务消息不能形成完整故障恢复。请求终态、查询和释放待办已实现，但长期在途扫描、Redis 数据丢失恢复仍未实现，对账仍只观察差异。
- **落库不延迟**：创建消息在事务提交后可被消费，但异步落库仍有短暂窗口，秒付时 DB 可能尚无订单。只有超时关单使用延迟级别 `5`（见 §5）。请求结果未知、后来经回查提交的订单可能没有关单延迟消息，依靠现有 DB 超时扫描兜底。

#### 请求结果查询

登录后调用 `GET /voucher-order/result/{id}`，只允许查询本人的请求。结果优先读取 MySQL；没有持久化终态时，只读 Redis 预占结果，不执行会封口的 Lua。

| `data.state` | 含义 |
|---|---|
| `PROCESSING` | 已预占，尚未观察到数据库终态；不能支付 |
| `UNPAID` / `PAID` / `CLOSED` | 数据库订单已创建，当前待支付 / 已支付 / 已关闭 |
| `USED` / `REFUNDING` / `REFUNDED` | 沿用现有订单状态 |
| `REJECTED` | 明确拒绝，`reason` 提供原因 |

未找到记录、记录损坏或归属不匹配统一返回不可查询，不将“没查到”当作拒绝；基础设施异常仍走错误响应。查询的 `success=true` 只表示成功读到结果，是否下单成功由 `state` 判断。Redis 故障时，已持久化的终态仍能通过数据库查询；HTTP 登录鉴权本身仍依赖 Redis。

`tb_order_request` 按订单号保存请求身份、`CREATED/REJECTED` 终态和释放待办。事务中的 `PROCESSING` 行用于串行化同一请求，正常不会作为半完成状态单独提交。预占阶段的明确拒绝在向 Broker 返回回滚前持久化；保存失败返回 `UNKNOWN` 等待回查，代价是拒绝路径也增加数据库写入。已成功预占但消费者未落库的请求仍只依赖 Redis/MQ，尚无超期自动终止任务。

### 3. 缓存：穿透 / 击穿 / 雪崩

| 问题 | 方案 | 取舍 |
|---|---|---|
| 穿透（查不存在 key） | 缓存空值 + 短 TTL（`CACHE_NULL_TTL`） | 相比布隆过滤器无误判率、无新组件依赖 |
| 击穿（热点 key 失效瞬间） | 逻辑过期（TTL 存 value）+ 互斥锁 + 线程池异步重建 | 保可用性，牺牲瞬时一致性（AP） |
| 雪崩（大量 key 同时失效） | TTL 加随机值 + 热点逻辑过期 + 降级 | - |

### 4. 滑动窗口限流（注解 + AOP + Lua）

```java
@RateLimit(time = 1, count = 5, limitType = LimitType.IP) // 单 IP 每秒最多 5 次
public Result seckillVoucher(@PathVariable("id") Long voucherId) { ... }
```

- 切面 `RateLimitAspect` 拦截 `@RateLimit` 注解，执行 `rateLimit.lua`。
- Lua 滑动窗口：`ZREMRANGEBYSCORE` 清窗口外 → `ZADD` 记当前时间戳 → `ZCARD` 统计，原子计数，杜绝并发超限。
- 支持 `DEFAULT`（全局）/ `IP` / `USER` 三维度，超限返回 HTTP 429。

### 5. 超时订单自动关闭（延迟消息 + 定时兜底）

**双保险机制**：

1. **RocketMQ 延迟消息精准触发（主）**：秒杀下单时发送一条 `delayLevel=5`（≈1 分钟）的延迟消息到 `seckill-order-close-topic`，到期由 `OrderTimeoutListener` 消费并检查关单——在超时时刻精准触发，避免定时轮询的轮询间隔误差。
2. **Spring Task 定时扫描（兜底）**：`OrderTimeoutTask` 每 30 秒扫描超时（1 分钟）未支付订单，兜底延迟消息丢失 / 消费失败的场景；直接按数据库到期状态扫描，不再依赖 Redis 集合是否存在。扫描和服务内 CAS 都使用数据库时间判断满 1 分钟，避免应用与数据库时区不同导致提前关单。

两路统一走 `IVoucherOrderService#closeTimeoutOrder`（**到期校验 + 乐观锁 + 幂等**），在同一个数据库事务内：

1. `update tb_voucher_order set status=4 where id=? and status=1` —— 与支付回调互斥，只关未支付
2. `update tb_seckill_voucher set stock=stock+1 where voucher_id=?` —— DB 库存回补
3. 将 `tb_order_request.release_pending` 置为待处理；任一步失败，关单、DB 回补和待办一起回滚。

`ReservationReleaseTask` 每 5 秒读取最多 100 项已提交待办，调用 Lua 核对订单归属并释放 Redis，成功后清除待办。失败将下次尝试推迟 30 秒，重启后仍可继续；缺少归属或库存等无法安全释放的情况保留待办并记录告警，不猜测回补。

Lua 释放后保留订单级凭据：如果 Redis 已成功、DB 完成标记写入失败，即使用户已重新购买，旧任务重试也能确认已完成，不重复加库存或影响新预占。业务拒绝只释放 Redis，不增加未曾扣减的 DB 库存。关单返回成功表示数据库已关闭，Redis 资格通常在随后任务完成时恢复。

旧订单在新版关单时会创建请求记录，但不会自动恢复已经取消且缺少待办的历史故障；旧 Set 无归属等数据仍需离线核查。

定时扫描依赖 `tb_voucher_order(status, create_time)` 联合索引，避免全表扫描。

### 6. 数据一致性对账

`StockReconcileTask` 每 10 分钟比对所有秒杀券的 Redis 与 DB：

- **比对项**：Redis 库存 / Redis 下单集合大小 vs DB 库存 / DB 有效订单数（未取消）。
- **只读观察**：不覆盖任一侧库存。Redis 已预占、消费者尚未落库时的正常差异不能当作修正依据。
- **差异日志**：快照不一致可能来自在途操作或异常，需结合订单和消息处理状态复核；不会自动补单。

### 7. 缓存删除失败补偿（Cache Aside 一致性）

更新 DB 后删除缓存失败会导致旧数据长期驻留（本仓库店铺缓存用的是逻辑过期，无物理 TTL，风险更大）。`ShopServiceImpl#update` 的删除缓存步骤做了三层兜底：

1. **同步删除**：DB 更新后立即 `delete` 缓存。
2. **RocketMQ 补偿**：删除失败时发消息到 `cache-delete-topic`，`CacheDeleteListener` 消费后重试删除，失败抛异常由 RocketMQ 重投。
3. **物理 TTL 兜底**：写入逻辑过期缓存时同时设置"逻辑过期 + 60s 余量"的物理 TTL（`CacheClient#setWithLogicalExpire`），即使补偿也失败，缓存最终也会被物理过期淘汰，保证最终一致。

### 8. 支付回调乐观锁（并发状态流转）

支付成功回调与超时关单可能并发。利用 **数据库行锁 + CAS 条件** 实现"二选一"：

- 支付回调：`update tb_voucher_order set status=2 where id=? and status=1`（未支付 → 已支付）
- 超时关单：`update tb_voucher_order set status=4 where id=? and status=1`（未支付 → 已取消）

两个 SQL 同时执行时只有一方更新成功。若支付回调落在已取消订单上（影响 0 行），触发**原路退回**（退款），避免"用户已付款但库存被释放"的超卖风险。参见 `VoucherOrderServiceImpl#payCallback`。

### 9. 全局唯一 ID 与分布式锁

- **RedisIdWorker**：`1 位符号位 + 31 位时间戳（秒）+ 32 位按天自增序列号`组成的 64 位 ID（类雪花结构），替代数据库自增。**注意：与标准雪花不同，它没有机器位**，全局唯一性由"所有节点共用同一个 Redis 计数器"（`icr:{keyPrefix}:{yyyy:MM:dd}`）保证，而非机器位隔离。
- **分布式锁**：演进路径为「自研 `SimpleRedisLock`（SETNX + Lua 释放）→ Redisson」，但**秒杀下单链路最终靠 Lua 原子性替代了分布式锁，性能与正确性都更优**（见第 3 节）。自研锁类已随该次重构删除（可从 git 历史查看），`RedissonConfig` 保留作为后续需要真正串行化场景的接入点，**当前无业务调用点**。

---

## 性能与稳定性

- **削峰**：成功预占后异步创建订单，数据库写入由消费者处理；明确拒绝需同步保存请求结果，因此售罄/重复请求吞吐仍受数据库写入能力影响。
- **抗超卖**：库存扣减与一人一单校验在 Redis 原子完成，不依赖 DB 行锁。
- **缓存保护**：穿透 / 击穿均有兜底，热点 key 失效不击穿 DB。
- **限流防护**：刷券、爬虫等异常流量在入口被滑动窗口拦截，防止系统过载。

> 说明：仓库不内置压测脚本与性能数据。若要量化"优化效果"，建议配合 JMeter 对本机秒杀接口做并发压测，对比 MySQL 直连与 Redis+Lua 两版的吞吐 / RT 数据。

本轮定向回归使用 JDK 21。无需中间件的单元测试：

```sh
mvn -s maven-settings.xml -Dtest=SeckillVoucherListenerTest,SeckillTransactionListenerTest,VoucherOrderCreationTest,VoucherOrderReservationTest,OrderResultQueryTest,ReservationReleaseTaskTest,OrderTimeoutTaskTest,StockReconcileTaskTest test
```

`SeckillReservationScriptTest` 直接运行生产 Lua，覆盖订单归属、重复释放、迟到释放、回查封口、取消重买后的历史回查和 Lua 成功后响应丢失。显式选择本机测试 Redis 端口后运行；仅创建和清理随机券号、订单号的 Key，不清库，也不连接应用配置中的 Redis。未设置端口时跳过。

```sh
CITYHUB_TEST_REDIS_PORT=16379 \
mvn -s maven-settings.xml -Dtest=SeckillReservationScriptTest test
```

`SeckillTransactionMessageTest` 使用真实 Redis 和 RocketMQ，验证 Spring 事务监听器注册、正常提交、预占响应丢失后的 Broker 回查，以及未执行预占的封口回滚。测试允许消息重复投递，并检查预占库存不重复扣减。只接受显式本机端口，不读取应用 YAML，也不连接 MySQL；未设置环境变量时跳过。

仅在独立临时 Broker 上运行：需允许创建 Topic 和订阅组，并设置 `transactionTimeOut=1000`、`transactionCheckInterval=1000`、`transactionCheckMax=20`，使故障回查在测试等待窗口内完成。测试创建唯一的事务 Topic 和客户端组，结束后清理 Redis 测试键并关闭客户端；MQ 元数据随临时 Broker 一起清理。

```sh
CITYHUB_TEST_REDIS_PORT=16379 CITYHUB_TEST_MQ_NAMESERVER=127.0.0.1:19876 \
mvn -s maven-settings.xml -Dtest=SeckillTransactionMessageTest test
```

`VoucherOrderPersistenceTest` 使用真实 Spring 事务代理和 MySQL，覆盖重复投递、故障回滚及并发扣减。设置 `CITYHUB_TEST_DB_URL` 与 `CITYHUB_TEST_DB_PASSWORD` 后显式运行；URL 仅接受本机端口上的 `cityhub_test_*` 数据库，测试会重建其中的订单、秒杀券和请求结果表，覆盖拒绝、终态写入失败回滚、同请求/同用户并发、到期校验及释放待办事务。未设置环境变量时该测试跳过，不连接应用配置中的数据库。另设置 `CITYHUB_TEST_REDIS_PORT` 可运行跨 MySQL/Redis 的关单、释放回写失败、重买及旧待办恢复场景；只使用随机 Redis 测试键。

```sh
CITYHUB_TEST_DB_URL='jdbc:mysql://127.0.0.1:3306/cityhub_test_consistency?useSSL=false&allowPublicKeyRetrieval=true' \
CITYHUB_TEST_DB_PASSWORD='<测试库 root 密码>' \
mvn -s maven-settings.xml -Dtest=VoucherOrderPersistenceTest test
```

---

## 实现状态清单

> 与仓库代码严格对应，如实区分「已实现」与「设计思考」。

| 设计 | 状态 |
|---|---|
| Redis + Lua 秒杀（不超卖 / 一人一单） | ✅ 已实现（`seckill.lua` + `VoucherOrderServiceImpl`） |
| RocketMQ 事务消息 + Redis 预占回查 | ✅ 已实现（`SeckillTransactionListener` + `seckill.lua`），消费者继续保持事务与幂等 |
| 全局唯一 ID | ✅ 已实现（`RedisIdWorker`） |
| 逻辑过期缓存（防击穿） | ✅ 已实现（`CacheClient#queryWithLogicalExpire`） |
| 缓存空值（防穿透） | ✅ 已实现（`CacheClient#queryWithPassThrough`） |
| 滑动窗口限流（注解 + 切面 + Lua） | ✅ 已实现（`RateLimitAspect` + `rateLimit.lua`） |
| 超时订单定时关单（Spring Task） | ✅ 已实现（`OrderTimeoutTask`） |
| 秒杀数据对账（只读差异观察） | ✅ 已实现（`StockReconcileTask`，不自动修正或补单） |
| 缓存删除失败 MQ 补偿 + 物理 TTL 兜底 | ✅ 已实现（`ShopServiceImpl#update` + `CacheDeleteListener`） |
| 支付回调乐观锁（状态流转 / 退款） | ✅ 已实现（`VoucherOrderServiceImpl#payCallback`） |
| 分布式锁（SETNX → Redisson） | 📦 已演进为 Lua 原子方案（锁类已删，`RedissonConfig` 保留待用；当前无调用点） |
| 登录 / 点赞 / 关注 / 附近（GEO）/ 签到（BitMap） | ✅ 已实现 |
| 秒杀活动时间校验（`begin_time` / `end_time`） | ⬜ 字段已存但未参与下单判断（见「后续计划」） |
| UV 统计（HyperLogLog） | ⬜ 代码未实现 |
| Caffeine 本地二级缓存（秒杀库存读路径） | ✅ 已实现（`SeckillStockCache` + `GET /voucher/seckill/stock/{id}`） |
| RocketMQ 延迟消息关单（1 分钟）+ 定时扫描兜底 | ✅ 已实现（`OrderTimeoutListener` + `OrderTimeoutTask`） |
| Redis 预占释放 | ✅ 关单或消费拒绝同事务保存待办，后台重试；Lua 校验订单归属并保留释放凭据 |
| 请求终态与查询 | ✅ MySQL 保存成功/拒绝；`GET /voucher-order/result/{id}` 校验归属，区分处理中和业务订单状态 |

---

## 后续计划

事务消息已覆盖发送不确定时的预占回查，以下故障恢复仍未形成完整链路：

- **长期在途恢复**：为已预占但迟迟未落库的请求增加可定位、可与消费者互斥的超期恢复；当前 Broker 回查/消费重试耗尽后，不承诺自动形成终态。
- **数据保留与清理**：明确 Broker 回查、重投窗口后设计请求表、Redis 事务结果及释放凭据的安全清理，当前均不自动删除。对缺少归属、库存丢失等无法安全释放的待办，仍需人工核查。
- **支付渠道对接**：支付回调目前为模拟接口，未接真实支付宝 / 微信的验签、退款等能力。
- **秒杀活动时间校验**：`tb_seckill_voucher` 已有 `begin_time` / `end_time`，但下单链路的 `seckill.lua` 只判断库存与一人一单，未校验活动是否开始 / 结束。生产需在 Lua 中增加时间判断，或由定时任务在开始时报时预热、结束时清理 Key。
- **Redis 持久化策略**：项目仅提供 `spring.data.redis` 连接配置，未声明 RDB / AOF 策略。Redis 整体宕机且无持久化时 `seckill:stock` 会丢失，恢复后 Lua 因取不到库存 Key 返回 `-1`（表现为"秒杀已结束"）。生产需显式开启 AOF（`appendonly yes`）并配置主从。

---

## License

本项目为学习 / 面试用途，业务逻辑参考经典"大众点评"系统。基于 [MIT](LICENSE) 协议开源。
