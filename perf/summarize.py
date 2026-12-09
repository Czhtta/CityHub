"""由 run.sh 调用：读取 JMeter 结果与不变量 JSON，生成 summary.md。参数全部来自环境变量。"""
import csv, json, os, subprocess
from collections import Counter

E = os.environ.get
run = E("RUN")


def sh(cmd):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=20).stdout.strip()
    except Exception:
        return "?"


stats = json.load(open(f"{run}/statistics.json")).get("buy", {})
codes, biz = Counter(), Counter()
with open(f"{run}/results.jtl", newline="") as f:
    for row in csv.DictReader(f):
        if row["label"] != "buy":
            continue
        codes[row["responseCode"]] += 1
        if row["responseCode"] == "200":
            biz["success" if row.get("biz") == "1" else "rejected"] += 1
inv = json.load(open(f"{run}/invariants.json")) if os.path.exists(f"{run}/invariants.json") else {}

ncpu, mem = sh("docker info --format '{{.NCPU}} {{.MemTotal}}'").split() or ("?", "0")
fmt = lambda v: f"{v:.1f}" if isinstance(v, float) and not v.is_integer() else str(int(v)) if isinstance(v, float) else str(v)
lines = [
    f"# {E('SCENARIO')} / {E('MODE')}  ({os.path.basename(run)})", "",
    "## Environment (caliber)",
    f"- Machine: {sh('sysctl -n machdep.cpu.brand_string')}, {sh('sysctl -n hw.ncpu')} cores, {int(sh('sysctl -n hw.memsize') or 0) / 2**30:.0f} GB RAM",
    f"- Docker Desktop: {ncpu} CPUs / {int(mem) / 2**30:.1f} GB; app1/app2 limited to 2 CPU / 1.5 GB each; nginx -> app1, app2",
    "- Load generator: JMeter 5.6.3 in a container on the compose network, hitting nginx directly (avoids macOS ephemeral-port exhaustion and Docker Desktop port forwarding). Everything shares one host: numbers are relative, not production capacity.",
    "- perf profile: rate limits raised (see application-perf.yaml)", "",
    "## Parameters",
    f"- mode={E('MODE')} users={E('USERS')} supply={E('SUPPLY')} limit_per_user={E('LIMIT')} collection_id={E('CID')}",
    f"- threads={E('THREADS')} loops={E('LOOPS')} rampup={E('RAMPUP')}s sync_gate={E('SYNC')}",
    f"- faults: send_timeout={E('FAULT_SEND_TIMEOUT')} lost_commit={E('FAULT_LOST_COMMIT')} crash_after_reserve={E('FAULT_CRASH')}",
    f"- JMeter wall time ~{E('JMETER_SECS')}s; order pipeline settled at {E('ORDERS_SETTLED')} trade_order rows after {E('SETTLE_SECS')}s", "",
    "## JMeter: POST /trade/buy",
    "| samples | throughput req/s | mean ms | P50 | P90 | P95 | P99 | max | HTTP error % |",
    "|---|---|---|---|---|---|---|---|---|",
    "| " + " | ".join(fmt(stats.get(k, "n/a")) for k in (
        "sampleCount", "throughput", "meanResTime", "medianResTime", "pct1ResTime", "pct2ResTime", "pct3ResTime", "maxResTime", "errorPct")) + " |", "",
    f"- Business success (HTTP 200 and success=true): **{biz['success']}**",
    f"- Business rejected (HTTP 200, success=false, e.g. sold out / limit): {biz['rejected']}",
    f"- Response codes: {dict(codes)}", "",
    "## Invariants (spec section 0)",
    f"- DB orders (status:count/qty): {inv.get('ordersByStatus') or '-'}; flow DECREASE={inv.get('dbDecrease')} INCREASE={inv.get('dbIncrease')}",
    f"- Redis flow: {inv.get('redisFlow')}; Redis-only ids={inv.get('redisOnly')}, DB-only ids={inv.get('dbOnly')}",
    "", "| invariant | result | detail |", "|---|---|---|",
]
for c in inv.get("checks", []):
    lines.append(f"| {c['id']} | {'PASS' if c['pass'] else 'FAIL'} | {c['detail']} |")
if not inv:
    lines.append("| (not run) | - | - |")
open(f"{run}/summary.md", "w").write("\n".join(lines) + "\n")
