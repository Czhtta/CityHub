# throughput-c200 / sync  (20261210-044229-throughput-c200-sync)

## Environment (caliber)
- Machine: Apple M3 Pro, 12 cores, 18 GB RAM
- Docker Desktop: 12 CPUs / 7.7 GB; app1/app2 limited to 2 CPU / 1.5 GB each; nginx -> app1, app2
- Load generator: JMeter 5.6.3 in a container on the compose network, hitting nginx directly (avoids macOS ephemeral-port exhaustion and Docker Desktop port forwarding). Everything shares one host: numbers are relative, not production capacity.
- perf profile: rate limits raised (see application-perf.yaml)

## Parameters
- mode=sync users=30000 supply=30000 limit_per_user=1 collection_id=1
- threads=200 loops=150 rampup=2s sync_gate=false
- faults: send_timeout=0 lost_commit=0 crash_after_reserve=0
- JMeter wall time ~38s; order pipeline settled at 30000 trade_order rows after 5s

## JMeter: POST /trade/buy
| samples | throughput req/s | mean ms | P50 | P90 | P95 | P99 | max | HTTP error % |
|---|---|---|---|---|---|---|---|---|
| 30000 | 870.2 | 220.0 | 182 | 245 | 264 | 322 | 1330 | 0 |

- Business success (HTTP 200 and success=true): **30000**
- Business rejected (HTTP 200, success=false, e.g. sold out / limit): 0
- Response codes: {'200': 30000}

## Invariants (spec section 0)
- DB orders (status:count/qty): WAIT_PAY:30000/30000; flow DECREASE=30000 INCREASE=0
- Redis flow: {'DECREASE': 0, 'INCREASE': 0, 'ROLLBACK': 0}; Redis-only ids=0, DB-only ids=30000

| invariant | result | detail |
|---|---|---|
| I1 no-oversell | PASS | total_supply=30000 db_stock=0 valid_qty=30000 (stock+valid=30000) |
| I2 no-undersell (redis stock == db stock) | PASS | N/A (sync mode) redis_stock=30000 db_stock=0 |
| I3 flow parity (per order) | PASS | N/A (sync mode) redis_valid=0 db_valid=30000 redis_only=0 db_only=30000 redis_flow[DECREASE=0 INCREASE=0 ROLLBACK=0] |
| I4 per-user limit | PASS | users_over_limit=0 |
| I5 paid orders have DECREASE flow | PASS | paid_without_decrease=0 valid_without_decrease=0 |
