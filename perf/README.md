# perf: 压测工具

## 运行

前置：Docker Desktop、`jmeter`（5.x，在 PATH）、python3、JDK + Maven。

```bash
# 抢购：5000 人抢 100 件，每人限购 1，事务消息模式
MODE=tx-mq USERS=5000 SUPPLY=100 LIMIT=1 SCENARIO=buy perf/run.sh

# 对照组 / 故障注入 / 集合点
MODE=plain-mq USERS=5000 SUPPLY=100 FAULT_SEND_TIMEOUT=0.05 SCENARIO=fault perf/run.sh
perf/run.sh MODE=sync USERS=5000 SYNC=true
```

参数：`MODE`(tx-mq|plain-mq|sync) `USERS` `SUPPLY` `LIMIT` `THREADS`(默认=USERS) `LOOPS`(默认 1) `RAMPUP`(秒)
`SYNC`(true=集合点) `SCENARIO`(目录名) `FAULT_SEND_TIMEOUT` `FAULT_LOST_COMMIT` `FAULT_CRASH`(0~1) `SKIP_BUILD=1`。
每个 token 每次迭代消耗一行，`USERS >= THREADS*LOOPS`。

`run.sh` 的步骤：打包 -> `BROKER_IP=rmqbroker` 重建 broker 与 app1/app2/nginx -> 等 nginx 通 -> `/perf/reset`
-> `/perf/users` 造 token -> 管理员建藏品并预热 -> JMeter 非 GUI -> 等 `trade_order` 行数 5 秒不变（最多 120 秒）
-> `check_invariants.sh` -> 生成 `perf/results/<时间>-<场景>-<模式>/summary.md`。

单独使用：
- `perf/check_invariants.sh <collectionId>`：只读，查 I1–I5，任一失败退出码 1，末行 `INVARIANTS_JSON=`。
- `jmeter -n -t perf/detail.jmx -l out.jtl -Jhost=127.0.0.1 -Jport=8088 -JcollectionId=1 -Jthreads=200 -Jduration=30`：详情接口（缓存对比）。
- `jmeter -n -t perf/buy.jmx ...`：参数 `-Jhost -Jport -Jtokens -JcollectionId -Jthreads -Jrampup -Jloops -Jsync -JsyncTimeout`，加 `-Jsample_variables=biz` 才会在 JTL 中出现业务成功列。

提交策略：`summary.md`、`statistics.json`、`invariants.*` 入库；`dashboard/`、`*.jtl`、`tokens.csv`、`run.log` 被 `.gitignore` 忽略。

## 数字含义

- **samples / throughput**：`buy` 请求总数 / JMeter 统计的 req/s（含被拒绝的请求，不等于成交 TPS）。
- **mean / P50 / P90 / P95 / P99 / max**：`buy` 的响应时间（毫秒），来自 JMeter 看板的 `statistics.json`。
- **HTTP error %**：HTTP 状态码不是 200 的比例（限流 429、5xx、超时）。业务拒绝（已售罄、超限购）通常是 HTTP 200 + `success:false`，不算错误。
- **Business success**：HTTP 200 且响应体含 `"success":true`，即抢购请求被受理。tx-mq 下它表示"已预扣并确认提交"，订单随后异步落库；最终应等于 `SUPPLY`（用户数不少于供应量时）。
- **Invariants**：I1 不超卖（`stock>=0` 且 `stock+有效 qty==total_supply`）、I2 Redis 库存==DB 库存、I3 Redis 与 DB 的有效 DECREASE 订单集合逐单相等（给出 Redis-only / DB-only 数量）、I4 无用户超限购、I5 PAID 订单必有 DECREASE 流水。需等订单链路稳定后检查，所以 `run.sh` 先轮询落库。

## 口径与注意事项

- 压测机、JMeter、nginx、两个 app、MySQL、Redis、RocketMQ 全在同一台机器（M3 Pro 12C，Docker Desktop 12C/8GB），互相抢资源；结果只用于模式间相对比较，**不是生产容量**。
- app 使用 `SPRING_PROFILES_ACTIVE=perf`：开启 `/perf/**` 造数接口，并提高限流阈值（见 `application-perf.yaml`）。生产不得启用。
- `/perf/reset` 会清空订单、流水、支付、对账记录、藏品和 `nft:*`、`rd:order:*`、`rd:cache:*`、`rd:rl:*`，保留用户。
- 容器时区为 UTC，建藏品的活动窗口按 UTC 构造（开始时间留 5 分钟余量）。
- 压测时 `BROKER_IP=rmqbroker`，宿主机上的集成测试需要 `BROKER_IP=127.0.0.1`（默认），跑完压测后重建 broker 再跑 `mvn test`。
- tx-mq 的事务回查间隔 6 秒（`deploy/broker.conf`），故障注入场景需要更长的稳定等待，必要时手动再跑 `check_invariants.sh`。
