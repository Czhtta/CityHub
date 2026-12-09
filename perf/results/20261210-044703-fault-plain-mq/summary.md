# fault / plain-mq  (20261210-044703-fault-plain-mq)

## Environment (caliber)
- Machine: Apple M3 Pro, 12 cores, 18 GB RAM
- Docker Desktop: 12 CPUs / 7.7 GB; app1/app2 limited to 2 CPU / 1.5 GB each; nginx -> app1, app2
- Load generator: JMeter 5.6.3 in a container on the compose network, hitting nginx directly (avoids macOS ephemeral-port exhaustion and Docker Desktop port forwarding). Everything shares one host: numbers are relative, not production capacity.
- perf profile: rate limits raised (see application-perf.yaml)

## Parameters
- mode=plain-mq users=10000 supply=10000 limit_per_user=1 collection_id=1
- threads=200 loops=50 rampup=3s sync_gate=true
- faults: send_timeout=0.05 lost_commit=0 crash_after_reserve=0.01
- JMeter wall time ~16s; order pipeline settled at 9908 trade_order rows after 39s

## JMeter: POST /trade/buy
| samples | throughput req/s | mean ms | P50 | P90 | P95 | P99 | max | HTTP error % |
|---|---|---|---|---|---|---|---|---|
| 10000 | 1122.7 | 80.2 | 55 | 161 | 221.9 | 797.8 | 905 | 0 |

- Business success (HTTP 200 and success=true): **9507**
- Business rejected (HTTP 200, success=false, e.g. sold out / limit): 493
- Response codes: {'200': 10000}

## Invariants (spec section 0)
- DB orders (status:count/qty): WAIT_PAY:9908/9908; flow DECREASE=9908 INCREASE=0
- Redis flow: {'DECREASE': 9507, 'INCREASE': 0, 'ROLLBACK': 0}; Redis-only ids=92, DB-only ids=493

| invariant | result | detail |
|---|---|---|
| I1 no-oversell | PASS | total_supply=10000 db_stock=92 valid_qty=9908 (stock+valid=10000) |
| I2 no-undersell (redis stock == db stock) | FAIL | redis_stock=493 db_stock=92 |
| I3 flow parity (per order) | FAIL | redis_valid=9507 db_valid=9908 redis_only=92 db_only=493 redis_flow[DECREASE=9507 INCREASE=0 ROLLBACK=0] |
| I4 per-user limit | PASS | users_over_limit=0 |
| I5 paid orders have DECREASE flow | PASS | paid_without_decrease=0 valid_without_decrease=0 |
