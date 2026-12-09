#!/usr/bin/env bash
# 预先创建业务主题（8 个队列）。必须在应用启动前执行：
# 消费者组若先于主题启动，主题被生产者自动创建后，组会从最新位点开始消费，之前发出的消息被跳过。
set -euo pipefail
CT="${BROKER_CT:-raredrop-rmqbroker-1}"
for i in $(seq 1 30); do
  docker exec "$CT" sh /home/rocketmq/rocketmq-5.3.1/bin/mqadmin clusterList -n rmqnamesrv:9876 2>/dev/null | grep -q broker-a && break
  sleep 2
done
for t in rd-order-create rd-order-close rd-order-timeout; do
  docker exec "$CT" sh /home/rocketmq/rocketmq-5.3.1/bin/mqadmin updateTopic -n rmqnamesrv:9876 -c DefaultCluster \
    -t "$t" -r 8 -w 8 >/dev/null
  echo "topic ready: $t"
done
