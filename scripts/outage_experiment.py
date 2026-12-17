"""
Measures what LLMGate's failover buys during a provider outage.

Sends a steady stream of requests (new ones arrive on schedule whether or not earlier ones finished,
like real users) to one model, through three phases:
    healthy  ->  outage (provider forced to fail via /admin/chaos)  ->  recovered
and runs the whole thing twice: with fallback off (X-LLMGate-Fallback: off), then on.

    python scripts/outage_experiment.py                       # gpt-oss-20b, Groq outage, both modes
    python scripts/outage_experiment.py --rate 0.3 --phases 20,60,20 --modes on

Needs the gateway with LLMGATE_CHAOS_ENABLED=true (compose.yaml sets it). Standard library only.
Mind free-tier limits: the fallback models get the outage traffic.
"""
import argparse
import json
import random
import statistics
import threading
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("--url", default="http://localhost:8080")
p.add_argument("--model", default="gpt-oss-20b")
p.add_argument("--provider", default="groq", help="provider to break during the outage phase")
p.add_argument("--rate", type=float, default=0.4, help="requests per second")
p.add_argument("--phases", default="30,60,30", help="seconds: healthy,outage,recovered")
p.add_argument("--modes", default="off,on", help="fallback modes to run, in order")
p.add_argument("--stream-share", type=float, default=0.5)
args = p.parse_args()
healthy_s, outage_s, recovered_s = (int(x) for x in args.phases.split(","))
QUESTIONS = ["What is a circuit breaker?", "Define idempotency.", "What is p95 latency?", "What is backpressure?",
             "Why use exponential backoff?", "What is a token bucket?"]


def call(method, path, body=None):
    req = urllib.request.Request(args.url + path, method=method,
                                 data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read() or "null")


def one(phase, fallback):
    stream = random.random() < args.stream_share
    body = {"model": args.model, "stream": stream, "max_tokens": 200,
            "messages": [{"role": "user", "content": random.choice(QUESTIONS) + " One sentence."}]}
    headers = {"Content-Type": "application/json"}
    if not fallback:
        headers["X-LLMGate-Fallback"] = "off"
    req = urllib.request.Request(args.url + "/v1/chat/completions", json.dumps(body).encode(), headers)
    start = time.perf_counter()
    rec = {"phase": phase, "stream": stream}
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            text = r.read().decode()
            # A stream that broke after its 200 is still a failure for the user.
            ok = not (stream and ('"error"' in text or "[DONE]" not in text))
            rec.update(status=r.status if ok else "stream_error", ok=ok, served=r.headers.get("X-LLMGate-Model"),
                       attempts=int(r.headers.get("X-LLMGate-Attempts", 1)))
    except urllib.error.HTTPError as e:
        rec.update(status=e.code, ok=False, served=None, attempts=None)
    except Exception as e:
        rec.update(status=type(e).__name__, ok=False, served=None, attempts=None)
    rec["latency"] = time.perf_counter() - start
    return rec


def run(fallback):
    call("POST", "/admin/circuits/reset")
    call("DELETE", "/admin/chaos")
    results, futures, circuit_log = [], [], []
    plan = [("healthy", healthy_s, None), ("outage", outage_s, {"errorRate": 1.0, "status": 503}),
            ("recovered", recovered_s, "clear")]
    stop = threading.Event()

    def watch_circuits():  # sample breaker state once a second
        while not stop.is_set():
            try:
                for c in call("GET", "/admin/circuits"):
                    if c["name"].startswith(args.provider + ":"):
                        circuit_log.append((round(time.time() - t0), c["state"]))
            except Exception:
                pass
            stop.wait(1)

    t0 = time.time()
    threading.Thread(target=watch_circuits, daemon=True).start()
    with ThreadPoolExecutor(64) as pool:
        for phase, seconds, fault in plan:
            if fault == "clear":
                call("DELETE", f"/admin/chaos/{args.provider}")
            elif fault:
                call("PUT", f"/admin/chaos/{args.provider}", fault)
            print(f"  [{time.time() - t0:5.0f}s] {phase} ({seconds}s)", flush=True)
            end = time.time() + seconds
            while time.time() < end:  # open loop: arrivals don't wait for answers
                futures.append(pool.submit(one, phase, fallback))
                time.sleep(1 / args.rate)
        results = [f.result() for f in futures]
    stop.set()
    call("DELETE", "/admin/chaos")
    return results, circuit_log


def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(q * (len(xs) - 1))))] if xs else float("nan")


def summary(results):
    rows = []
    for phase in ["healthy", "outage", "recovered", "all"]:
        rs = [r for r in results if phase == "all" or r["phase"] == phase]
        ok = [r for r in rs if r["ok"]]
        lat = [r["latency"] for r in ok]
        rows.append({
            "phase": phase, "requests": len(rs), "success_pct": round(100 * len(ok) / len(rs), 1) if rs else 0,
            "p50_s": round(pct(lat, .5), 2), "p95_s": round(pct(lat, .95), 2),
            "served_by": dict(Counter(r["served"] for r in ok)),
            "failures": dict(Counter(str(r["status"]) for r in rs if not r["ok"])),
        })
    return rows


report = {"started": datetime.now().isoformat(timespec="seconds"), "args": vars(args), "runs": {}}
for mode in args.modes.split(","):
    print(f"\n=== fallback {mode}: {args.model}, {args.provider} outage, {args.rate} req/s ===")
    results, circuits = run(mode == "on")
    rows = summary(results)
    transitions = [c for i, c in enumerate(circuits) if i == 0 or c[1] != circuits[i - 1][1]]
    report["runs"][mode] = {"summary": rows, "circuit_transitions": transitions}
    print(f"  {'phase':10} {'reqs':>5} {'success':>8} {'p50':>7} {'p95':>7}  served by / failures")
    for r in rows:
        print(f"  {r['phase']:10} {r['requests']:5d} {r['success_pct']:7.1f}% {r['p50_s']:6.2f}s {r['p95_s']:6.2f}s  "
              f"{r['served_by']} {r['failures'] or ''}")
    print(f"  circuit {args.provider}: " + " -> ".join(f"{s}@{t}s" for t, s in transitions))

out = Path(__file__).resolve().parent.parent / "results"
out.mkdir(exist_ok=True)
f = out / f"outage-{datetime.now():%Y%m%d-%H%M%S}.json"
f.write_text(json.dumps(report, indent=2))
print(f"\nSaved {f}")
