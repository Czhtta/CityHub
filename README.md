# RareDrop — 数字藏品限量发售交易系统

限量藏品定时开售、瞬时抢购、超时关单、支付回调和对账。Spring Boot 3.2 单体应用，部署两个实例，前面用 nginx 做负载均衡。

技术栈：Spring Boot 3.2 · MySQL 8.4 · Redis 7.4 + Lua · RocketMQ 5.3（事务消息、定时消息）· Redisson · Caffeine · MyBatis-Plus · JMeter

> 本项目由 [J53616/CityHub](https://github.com/J53616/CityHub)（MIT，类大众点评练习项目）改造而来，git 历史保留了原作者的提交。原有的社交、点评模块已删除，交易链路按 `docs/spec.md` 重写。

## 核心设计

| 问题 | 做法 | 代码 |
|---|---|---|
| 抢购资格与扣减 | Redis Lua 一次完成时间窗、限购、库存校验，然后扣减并写入逐单流水 `DECREASE_<orderId>`；先校验、后写入，所有 key 用 `{cid}` hash tag | `lua/buy.lua` |
| Redis 扣减与落库的一致性 | RocketMQ 事务消息：半消息 → 本地事务执行 Lua → 提交 / 回滚；结果未知时由 Broker 回查 Redis 流水，回查没查到就写入 `ROLLBACK_` 封口，迟到的执行也无法再扣减 | `trade/TxDispatcher` |
| 幂等落库 | `inventory_flow(order_id, op_type)` 唯一索引 + 条件扣减 `stock >= qty`；重复投递时按 DB 状态补齐状态标记和定时消息 | `order/OrderWriter`、`trade/OrderCreateConsumer` |
| 超时关单 | 定时消息为主，Redisson 锁 + 游标分页扫描兜底；关单本身也是事务消息（`WHERE status='WAIT_PAY'` 条件更新），回补按订单号幂等，先回补 DB 再回补 Redis | `order/` |
| 支付与关单竞态 | 支付回调和关单都对状态做条件更新，只有一方成功；关单后到达的支付自动退款 | `pay/PayService` |
| 对账 | 下单后延迟做旁路验证；定时按订单号逐单比对 Redis 流水和 DB 流水，可自动修复的就修复，修复不了的登记为人工处理 | `check/` |
| 读多写少 | Caffeine 本地缓存 + Redis，通过 Pub/Sub 广播失效；本地"售罄"标记，售罄后请求不再访问 Redis | `collection/`、`common/cache/` |
| 限流 | 用户 / IP / 全局三个维度的滑动窗口限流（Redis ZSet + Lua，一次调用同时判定三个维度），只信任可信代理传来的 X-Forwarded-For | `common/ratelimit/` |

设计取舍见 `docs/adr/`。不变量 I1–I5（不超卖、不少卖、逐单流水一致、不超限购、关单后到达的支付必须退款）见 `docs/spec.md` §0，所有测试和压测都以它们为判定标准。

## 压测结果（单机，数字只能互相比较）

条件：M3 Pro 12 核，所有组件都跑在 Docker 里（应用 2 实例 × 2 CPU），JMeter 跑在同一 compose 网络里。完整报告见 [`perf/results/README.md`](perf/results/README.md)。

- **吞吐**：400 并发下单（每个请求都真实成交），事务消息异步落库 **2,219 req/s、P99 299 ms**；同步事务基线 964 req/s、P99 702 ms。两种模式错误率都是 0，不变量全部通过。这里比较的是请求受理速度；异步落库的速度约 810 单/s，和同步写入相当。
- **瞬时抢购**：1,000 个线程在集合点汇合后同时发请求，5,000 人抢 1,000 件：成交恰好 1,000 件，DB 和 Redis 库存都归零，逐单流水一致。
- **故障注入**：在 5% 发送超时、1% 扣减后崩溃的条件下，普通消息方案出现 493 单"DB 有、Redis 已回滚"和 92 单"Redis 扣了、没有订单"；事务消息方案在相同故障再加上 5% 提交结果丢失的条件下，靠回查全部收敛。

## 运行

```bash
docker compose -f deploy/docker-compose.yml up -d mysql redis rmqnamesrv rmqbroker
deploy/init-topics.sh          # 必须在应用启动前预建主题
mvn test                       # 集成测试连真实中间件
mvn -q -DskipTests package && java -jar target/raredrop-*.jar
```

压测：`MODE=tx-mq USERS=30000 THREADS=200 LOOPS=150 SUPPLY=30000 perf/run.sh`（参数见 `perf/README.md`）。

## 文档

- `docs/spec.md`：规格与验收标准
- `docs/adr/`：架构决策记录
- `docs/ai-practice.md`：这个项目怎样用 AI 代理开发（上下文工程、并行子代理、测试先行、独立审查）
- `CLAUDE.md`：给 AI 代理的项目约定

## License

MIT，见 `LICENSE`。
