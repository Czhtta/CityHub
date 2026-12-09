# RareDrop — 给 AI 代理的项目约定

数字藏品限量发售交易系统（Spring Boot 3.2 单体，双实例部署）。规格见 `docs/spec.md`，它是验收依据；取舍见 `docs/adr/`。

## 命令
- 依赖：`docker compose -f deploy/docker-compose.yml up -d mysql redis rmqnamesrv rmqbroker`（MySQL 3307、Redis 6380、NameServer 9876），然后 `deploy/init-topics.sh` 预建主题（必须在应用启动前）
- 构建：`mvn -q -DskipTests package`；测试：`mvn test`（集成测试连上面的真实容器，不用 mock 中间件）
- 单测一个类：`mvn test -Dtest=ClassName`

## 不变量（任何改动都不能破坏，见 spec §0）
I1 不超卖、I2 不少卖、I3 Redis 与 DB 流水逐单相等、I4 不超限购、I5 关单后的支付必须退款。

## 规则
- 所有 Redis Lua 的 key 通过 KEYS 传入，同一藏品的 key 用 `{cid}` hash tag。Lua 先校验、后写入。
- "调用失败"不等于"没成功"：发送超时、回查不到、DB 超时时**不做补偿**，交给回查 / 重试 / 对账。
- 幂等靠唯一索引（`inventory_flow(order_id, op_type)`、`pay_order(channel_trade_no)`），不靠先查后插。
- 状态流转一律条件更新：`WHERE id=? AND status=?`，看影响行数。
- 订单查询、取消、支付都要带 `user_id` 校验归属。
- 新逻辑必须带测试；一致性相关改动必须有并发或故障注入测试证明不变量成立。
- 不引入新依赖，除非 ADR 里写明理由。
- 包名 `com.raredrop`；旧的 `com.hmdp` 代码已删除，历史在 git 里。
