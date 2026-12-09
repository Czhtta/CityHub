#!/usr/bin/env bash
# 一键压测：构建 -> 起 app1/app2/nginx -> 造数 -> JMeter -> 等订单落库稳定 -> 不变量检查 -> summary.md
# 用法: MODE=tx-mq USERS=5000 SUPPLY=100 LIMIT=1 perf/run.sh      （也可写成 perf/run.sh MODE=sync USERS=2000）
# 参数(环境变量或 KEY=VAL 参数，括号内为默认值):
#   MODE(tx-mq) tx-mq|plain-mq|sync   USERS(2000)  SUPPLY(100)  LIMIT(1)
#   THREADS(=USERS) LOOPS(1) RAMPUP(5 秒) SYNC(false，true=集合点) SCENARIO(buy)
#   FAULT_SEND_TIMEOUT(0) FAULT_LOST_COMMIT(0) FAULT_CRASH(0)   故障注入概率 0~1
#   SKIP_BUILD(0) 设 1 跳过 mvn 打包与镜像重建（沿用上一次）  PORT(8088)
# 每个 token 只用于一个线程的一次迭代：USERS 应 >= THREADS*LOOPS。
set -euo pipefail
for a in "$@"; do export "${a?}"; done

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
MODE="${MODE:-tx-mq}"; USERS="${USERS:-2000}"; SUPPLY="${SUPPLY:-100}"; LIMIT="${LIMIT:-1}"
THREADS="${THREADS:-$USERS}"; LOOPS="${LOOPS:-1}"; RAMPUP="${RAMPUP:-5}"; SYNC="${SYNC:-false}"
SCENARIO="${SCENARIO:-buy}"; PORT="${PORT:-8088}"; SKIP_BUILD="${SKIP_BUILD:-0}"
FAULT_SEND_TIMEOUT="${FAULT_SEND_TIMEOUT:-0}"; FAULT_LOST_COMMIT="${FAULT_LOST_COMMIT:-0}"; FAULT_CRASH="${FAULT_CRASH:-0}"
case "$MODE" in tx-mq|plain-mq|sync) ;; *) echo "bad MODE=$MODE" >&2; exit 2;; esac
JMETER="${JMETER:-$(command -v jmeter || echo perf/.tools/apache-jmeter-5.6.3/bin/jmeter)}"
[ -x "$JMETER" ] || { echo "jmeter not found: install it or unpack apache-jmeter-5.6.3 into perf/.tools/ (see perf/README.md)" >&2; exit 2; }
(( USERS >= THREADS * LOOPS )) || echo "WARN: USERS < THREADS*LOOPS, some threads will stop early (no token left)" >&2

RUN="perf/results/$(date +%Y%m%d-%H%M%S)-${SCENARIO}-${MODE}"
mkdir -p "$RUN"
exec > >(tee "$RUN/run.log") 2>&1
echo "run dir: $RUN"
URL="http://127.0.0.1:$PORT"
DC=(docker compose -f deploy/docker-compose.yml --profile app)

# --- 1. build + deploy ------------------------------------------------------
if [[ "$SKIP_BUILD" != 1 ]]; then mvn -q -DskipTests package; fi
export BROKER_IP=rmqbroker
export RAREDROP_TRADE_MODE="$MODE"
export RAREDROP_FAULT_SEND_TIMEOUT_RATE="$FAULT_SEND_TIMEOUT"
export RAREDROP_FAULT_LOST_COMMIT_RATE="$FAULT_LOST_COMMIT"
export RAREDROP_FAULT_CRASH_AFTER_RESERVE_RATE="$FAULT_CRASH"
export SPRING_PROFILES_ACTIVE=perf
# 依赖不重建（保留数据）；broker 需带新的 BROKER_IP 重建；--no-deps 避免连带重建 mysql/redis
"${DC[@]}" up -d mysql redis rmqnamesrv
"${DC[@]}" up -d --no-deps --force-recreate rmqbroker
sleep 10
BUILD=(); [[ "$SKIP_BUILD" == 1 ]] || BUILD=(--build)
"${DC[@]}" up -d --no-deps "${BUILD[@]}" --force-recreate app1 app2 nginx

echo "waiting for app via nginx ..."
for i in $(seq 1 90); do
  code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 3 "$URL/collection/0" || true)
  [[ "$code" != 000 && "$code" != 502 && "$code" != 503 && "$code" != 504 ]] && break
  sleep 2
  [[ $i == 90 ]] && { echo "app not healthy after 180s" >&2; "${DC[@]}" logs --tail 50 app1 >&2; exit 1; }
done
# 两个实例都要起来：nginx 轮询，多探几次
for _ in 1 2 3 4 5 6; do curl -s -o /dev/null --max-time 3 "$URL/collection/0" || true; done

# --- 2. seed ----------------------------------------------------------------
curl -sf -X POST "$URL/perf/reset" >/dev/null
TOKENS="$ROOT/$RUN/tokens.csv"
curl -sf -X POST "$URL/perf/users?count=$USERS" -o "$TOKENS"
echo "tokens: $(grep -c . "$TOKENS")"
ADMIN=$(curl -sf "$URL/perf/admin-token")
# 容器时区是 UTC，用 UTC 时间构造活动窗口；begin 留 5 分钟余量吸收宿主机与 Docker VM 的时钟差
BEGIN=$(date -u -v-5M +%Y-%m-%dT%H:%M:%S); END=$(date -u -v+2H +%Y-%m-%dT%H:%M:%S)
RESP=$(curl -sf -X POST "$URL/admin/collection" -H "authorization: $ADMIN" -H 'Content-Type: application/json' \
  -d "{\"name\":\"perf\",\"price\":100,\"totalSupply\":$SUPPLY,\"limitPerUser\":$LIMIT,\"beginTime\":\"$BEGIN\",\"endTime\":\"$END\"}")
CID=$(python3 -I -c 'import json,sys; d=json.loads(sys.argv[1]); assert d["success"], d; print(d["data"])' "$RESP")
curl -sf -X POST "$URL/admin/collection/$CID/preheat" -H "authorization: $ADMIN" | python3 -I -c 'import json,sys; d=json.load(sys.stdin); assert d["success"], d'
echo "collection id: $CID"

# --- 3. JMeter --------------------------------------------------------------
JMETER_START=$(date +%s)
"$JMETER" -n -t perf/buy.jmx -l "$RUN/results.jtl" -e -o "$RUN/dashboard" \
  -Jhost=127.0.0.1 -Jport="$PORT" -Jtokens="$TOKENS" -JcollectionId="$CID" \
  -Jthreads="$THREADS" -Jrampup="$RAMPUP" -Jloops="$LOOPS" -Jsync="$SYNC" \
  -Jsample_variables=biz -Jjmeter.save.saveservice.output_format=csv \
  -Jjmeter.reportgenerator.overall_granularity=1000
cp "$RUN/dashboard/statistics.json" "$RUN/statistics.json"

# --- 4. 等订单链路稳定（trade_order 行数连续 5s 不变，最多 120s）-------------
SETTLE_START=$(date +%s); last=-1; stable=0
for _ in $(seq 1 120); do
  n=$(docker exec raredrop-mysql-1 mysql -uroot -praredrop -N -B raredrop -e "SELECT COUNT(*) FROM trade_order WHERE collection_id=$CID" 2>/dev/null)
  if [[ "$n" == "$last" ]]; then stable=$((stable+1)); else stable=0; last=$n; fi
  (( stable >= 5 )) && break
  sleep 1
done
SETTLE_SECS=$(( $(date +%s) - SETTLE_START ))
echo "orders settled at $last rows after ${SETTLE_SECS}s"

# --- 5. invariants + summary ------------------------------------------------
set +e
perf/check_invariants.sh "$CID" | tee "$RUN/invariants.txt"
set -e
grep '^INVARIANTS_JSON=' "$RUN/invariants.txt" | sed 's/^INVARIANTS_JSON=//' > "$RUN/invariants.json"

RUN="$RUN" MODE="$MODE" SCENARIO="$SCENARIO" USERS="$USERS" SUPPLY="$SUPPLY" LIMIT="$LIMIT" THREADS="$THREADS" LOOPS="$LOOPS" \
RAMPUP="$RAMPUP" SYNC="$SYNC" FAULT_SEND_TIMEOUT="$FAULT_SEND_TIMEOUT" FAULT_LOST_COMMIT="$FAULT_LOST_COMMIT" FAULT_CRASH="$FAULT_CRASH" \
CID="$CID" SETTLE_SECS="$SETTLE_SECS" ORDERS_SETTLED="$last" JMETER_SECS="$(( SETTLE_START - JMETER_START ))" \
  python3 -I perf/summarize.py
echo "summary: $RUN/summary.md"
