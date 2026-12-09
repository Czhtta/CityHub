#!/usr/bin/env bash
# 用法: perf/check_invariants.sh <collectionId>   （只读；订单链路稳定后再跑）
# 通过 docker exec 查 MySQL / Redis，检查 spec §0 的 I1–I5。任一 FAIL 则退出码 1。
# 最后一行 INVARIANTS_JSON={...} 供 run.sh 解析。
set -uo pipefail
CID="${1:?usage: check_invariants.sh <collectionId>}"
[[ "$CID" =~ ^[0-9]+$ ]] || { echo "collectionId must be numeric" >&2; exit 2; }
MYSQL_CT="${MYSQL_CT:-raredrop-mysql-1}"
REDIS_CT="${REDIS_CT:-raredrop-redis-1}"

q() { docker exec "$MYSQL_CT" mysql -uroot -praredrop -N -B raredrop -e "$1" 2>/dev/null; }
r() { docker exec "$REDIS_CT" redis-cli "$@"; }

TOTAL=$(q "SELECT IFNULL(total_supply,-1) FROM collection WHERE id=$CID"); TOTAL=${TOTAL:--1}
DBSTOCK=$(q "SELECT IFNULL(stock,-1) FROM collection WHERE id=$CID"); DBSTOCK=${DBSTOCK:--1}
VALID_QTY=$(q "SELECT IFNULL(SUM(qty),0) FROM trade_order WHERE collection_id=$CID AND status IN ('WAIT_PAY','PAID')")
ORDERS_BY_STATUS=$(q "SELECT status, COUNT(*), SUM(qty) FROM trade_order WHERE collection_id=$CID GROUP BY status" | awk '{printf "%s%s:%s/%s", (NR>1?",":""), $1, $2, $3}')
FLOW_DEC=$(q "SELECT COUNT(*) FROM inventory_flow WHERE collection_id=$CID AND op_type='DECREASE'")
FLOW_INC=$(q "SELECT COUNT(*) FROM inventory_flow WHERE collection_id=$CID AND op_type='INCREASE'")
OVER_LIMIT=$(q "SELECT COUNT(*) FROM (SELECT o.user_id FROM trade_order o WHERE o.collection_id=$CID AND o.status IN ('WAIT_PAY','PAID') GROUP BY o.user_id HAVING SUM(o.qty) > (SELECT limit_per_user FROM collection WHERE id=$CID)) t")
NO_FLOW=$(q "SELECT COUNT(*) FROM trade_order o WHERE o.collection_id=$CID AND o.status IN ('WAIT_PAY','PAID') AND NOT EXISTS (SELECT 1 FROM inventory_flow f WHERE f.order_id=o.id AND f.op_type='DECREASE')")
PAID_NO_FLOW=$(q "SELECT COUNT(*) FROM trade_order o WHERE o.collection_id=$CID AND o.status='PAID' AND NOT EXISTS (SELECT 1 FROM inventory_flow f WHERE f.order_id=o.id AND f.op_type='DECREASE')")
REDIS_STOCK=$(r GET "nft:{$CID}:stock"); REDIS_STOCK=${REDIS_STOCK:-nil}

TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
r HKEYS "nft:{$CID}:flow" > "$TMP/redis_fields.txt"
q "SELECT order_id FROM inventory_flow WHERE collection_id=$CID AND op_type='DECREASE'" > "$TMP/db_dec.txt"
q "SELECT order_id FROM inventory_flow WHERE collection_id=$CID AND op_type='INCREASE'" > "$TMP/db_inc.txt"

python3 -I - "$CID" "$TMP" "$TOTAL" "$DBSTOCK" "$VALID_QTY" "$ORDERS_BY_STATUS" "$FLOW_DEC" "$FLOW_INC" \
    "$OVER_LIMIT" "$NO_FLOW" "$PAID_NO_FLOW" "$REDIS_STOCK" <<'PY'
import json, sys
cid, tmp, total, dbstock, valid_qty, by_status, flow_dec, flow_inc, over, noflow, paid_noflow, rstock = sys.argv[1:]
total, dbstock, valid_qty, flow_dec, flow_inc, over, noflow, paid_noflow = map(int, (total, dbstock, valid_qty, flow_dec, flow_inc, over, noflow, paid_noflow))
rd = {"DECREASE": set(), "INCREASE": set(), "ROLLBACK": set()}
for line in open(f"{tmp}/redis_fields.txt"):
    line = line.strip()
    if "_" in line:
        k, oid = line.split("_", 1)
        if k in rd: rd[k].add(oid)
read = lambda f: {l.strip() for l in open(f"{tmp}/{f}") if l.strip()}
db_valid = read("db_dec.txt") - read("db_inc.txt")
rd_valid = rd["DECREASE"] - rd["INCREASE"]
redis_only, db_only = sorted(rd_valid - db_valid), sorted(db_valid - rd_valid)

res = []
sync = __import__("os").environ.get("MODE") == "sync"  # sync 基线不经过 Redis 库存，I2/I3 不适用
def check(name, ok, detail, na=False):
    res.append({"id": name, "pass": True if na else bool(ok), "na": na, "detail": ("N/A (sync mode) " if na else "") + detail})

found = total >= 0
check("I1 no-oversell", found and dbstock >= 0 and dbstock + valid_qty == total,
      f"total_supply={total} db_stock={dbstock} valid_qty={valid_qty} (stock+valid={dbstock + valid_qty})")

check("I2 no-undersell (redis stock == db stock)", rstock != "nil" and int(rstock) == dbstock,
      f"redis_stock={rstock} db_stock={dbstock}", na=sync)
check("I3 flow parity (per order)", not redis_only and not db_only,
      f"redis_valid={len(rd_valid)} db_valid={len(db_valid)} redis_only={len(redis_only)} db_only={len(db_only)}"
      f" redis_flow[DECREASE={len(rd['DECREASE'])} INCREASE={len(rd['INCREASE'])} ROLLBACK={len(rd['ROLLBACK'])}]", na=sync)
check("I4 per-user limit", over == 0, f"users_over_limit={over}")
check("I5 paid orders have DECREASE flow", paid_noflow == 0, f"paid_without_decrease={paid_noflow} valid_without_decrease={noflow}")

print(f"== invariants for collection {cid} ==")
print(f"DB orders (status:count/qty): {by_status or '-'}")
print(f"DB flow: DECREASE={flow_dec} INCREASE={flow_inc}")
for x in res:
    print(f"[{'N/A' if x['na'] else 'PASS' if x['pass'] else 'FAIL'}] {x['id']}: {x['detail']}")
if redis_only: print("redis-only ids (first 10):", redis_only[:10])
if db_only: print("db-only ids (first 10):", db_only[:10])
out = {"collectionId": int(cid), "allPass": all(x["pass"] for x in res), "checks": res,
       "totalSupply": total, "dbStock": dbstock, "redisStock": rstock, "validQty": valid_qty,
       "ordersByStatus": by_status, "dbDecrease": flow_dec, "dbIncrease": flow_inc,
       "redisFlow": {k: len(v) for k, v in rd.items()}, "redisOnly": len(redis_only), "dbOnly": len(db_only),
       "usersOverLimit": over, "ordersWithoutDecrease": noflow}
print("INVARIANTS_JSON=" + json.dumps(out, ensure_ascii=False))
sys.exit(0 if out["allPass"] else 1)
PY
