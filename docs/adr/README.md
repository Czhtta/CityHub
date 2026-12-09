# 架构决策记录（ADR）

每条：背景 → 决定 → 备选与放弃理由 → 后果。AI 代为做出的决定都记在这里，供人事后复核。

## ADR-001 在原仓库上重写，而不是渐进改造
- 背景：原代码是券秒杀 + 点评社交；交易链路已有事务消息，但流水、限购 N 份、关单事务消息、逐单对账都没有，且 `tb_order_request` 等补丁层次较多。
- 决定：新分支 `feat/raredrop`，新包 `com.raredrop` 按 spec 重写；保留可复用的工具类（ID 生成、登录拦截器、逻辑过期缓存、限流切面）；旧代码删除，保留 git 历史与上游 MIT 署名。
- 放弃：在 `com.hmdp` 上逐步改名——每一步都要兼顾旧表和旧 key，改动量反而更大。
- 后果：旧的 45 问面试文档不再对应代码，归档到 `docs/legacy/`。

## ADR-002 两种事务消息共用一个监听器，按消息头分发
- 背景：rocketmq-spring 一个 `RocketMQTemplate` 只能绑定一个 `@RocketMQTransactionListener`。抢购和关单都是事务消息。
- 决定：一个 `TxDispatcher`，按消息头 `TX_TYPE`（BUY / CLOSE）分发到各自的执行与回查逻辑。
- 放弃：`@ExtRocketMQTemplateConfiguration` 定义第二个模板——多一套 producer group 配置，收益只是少一个 switch。

## ADR-003 DB 条件扣减失败时不回补 Redis
- 决定：订单标 FAILED 并告警，不回补 Redis。
- 理由：此时 Redis 与 DB 已不一致（如 Redis 主从切换），回补会放出更多名额，让更多人"抢到又失败"。以 DB 为准重建 Redis 需暂停售卖，属于人工操作。

## ADR-004 对照组（同步下单、普通消息）留在主代码里，用配置切换
- 背景：简历要写"对比同步下单与本方案"和"普通消息方案在超时故障下的表现"，数字必须真实跑出来。
- 决定：`raredrop.trade.mode=tx-mq|plain-mq|sync`，故障注入 `raredrop.fault.*` 默认全关。
- 后果：生产路径多了两个实现；它们只用于压测对比，默认不启用。

## ADR-005 压测时 BROKER_IP 切到容器网络
- 背景：Broker 注册给 NameServer 的地址必须对客户端可达；宿主机跑测试要 127.0.0.1，容器里的应用要服务名。
- 决定：compose 用 `BROKER_IP` 变量，默认 127.0.0.1；压测脚本以 `BROKER_IP=rmqbroker` 重建 broker。
- 放弃：用宿主机局域网 IP 同时满足两边——IP 随网络变化，流量还要绕宿主机一圈，影响压测数据。
