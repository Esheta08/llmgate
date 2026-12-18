"""
Load-tests the gateway in its own throwaway Docker stack, against a mock provider that takes exactly 100 ms.

    python3 bench/run.py                                      # everything, about 10 minutes
    python3 bench/run.py --scenarios cached --rates 1000 4000

Scenarios: direct (the mock alone, for comparison), proxy (cache off, all limits on), stream, cached (exact cache hits).
"""
import argparse
import json
import subprocess
import threading
import time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
RATES = {"direct": [100, 500, 1000, 2000], "proxy": [100, 500, 1000, 1500, 2000, 3000],
         "stream": [100, 300, 600, 1000], "cached": [500, 1000, 2000, 3000, 4000]}
p = argparse.ArgumentParser()
p.add_argument("--scenarios", nargs="+", default=list(RATES), choices=list(RATES))
p.add_argument("--rates", nargs="+", type=int)
p.add_argument("--seconds", type=int, default=20)
p.add_argument("--keep", action="store_true", help="leave the stack running afterwards")
p.add_argument("--note", default="")
args = p.parse_args()


def compose(*a, check=True):
    return subprocess.run(["docker", "compose", "-f", str(HERE / "compose.yaml"), *a], capture_output=True, text=True, check=check)


def step(scenario, rate, seconds):
    stats, done = [], threading.Event()

    def watch():
        while not done.is_set():
            out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.CPUPerc}} {{.MemUsage}}", "llmgate-bench-gateway-1"],
                                 capture_output=True, text=True).stdout.split()
            if out:
                stats.append((float(out[0].rstrip("%")), out[1]))

    t = threading.Thread(target=watch)
    t.start()
    r = compose("run", "--rm", "-T", "-e", f"SCENARIO={scenario}", "-e", f"RATE={rate}", "-e", f"SECONDS={seconds}",
                "k6", "run", "--quiet", "/bench/load.js", check=False)
    done.set()
    t.join()
    line = next((l for l in r.stdout.splitlines() if l.startswith("RESULT ")), None)
    if not line:
        raise SystemExit(r.stdout[-2000:] + r.stderr[-2000:])
    d = json.loads(line[7:])
    d.update(scenario=scenario, rate=rate, cpu_max=max((s[0] for s in stats), default=0), mem=stats[-1][1] if stats else "")
    return d


try:
    print("building and starting...", flush=True)
    compose("up", "-d", "--build", "--wait", "gateway")
    for s in ("proxy", "stream", "cached"):
        step(s, 300, 20)  # warm up: let the JVM compile the hot paths
    rows = []
    print(f"{'scenario':9}{'req/s':>6}{'ok':>9}{'failed':>8}{'dropped':>8}{'p50':>8}{'p95':>8}{'p99':>8}{'ttfb50':>8}{'ttfb99':>8}{'cpu%':>6}  mem")
    for s in args.scenarios:
        for rate in args.rates or RATES[s]:
            d = step(s, rate, args.seconds)
            rows.append(d)
            print(f"{s:9}{rate:>6}{d['ok']:>9}{d['sent'] - d['ok']:>8}{d['dropped']:>8}" + "".join(f"{d[k]:>8.1f}" for k in ("p50", "p95", "p99", "ttfb_p50", "ttfb_p99"))
                  + f"{d['cpu_max']:>6.0f}  {d['mem']}", flush=True)
            time.sleep(3)
    q = "select count(*), count(*) filter (where outcome <> 'success') from request_log"
    logged = compose("exec", "-T", "postgres", "psql", "-U", "llmgate", "-tAc", q).stdout.strip()
    print("request_log rows, not success:", logged)
    out = HERE.parent / "results" / f"load-{datetime.now():%Y%m%d-%H%M%S}.json"
    out.write_text(json.dumps({"note": args.note, "seconds": args.seconds, "request_log": logged, "rows": rows}, indent=1))
    print("saved", out.relative_to(HERE.parent))
finally:
    if not args.keep:
        compose("down", "-v", check=False)
