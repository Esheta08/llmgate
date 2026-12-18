"""
Shows the per-key limits holding under parallel load, on a running gateway. Creates short-lived keys and revokes them.

    python3 scripts/limits_demo.py --url http://localhost:8080

The budget part makes up to --paid small calls to gpt-oss-20b; everything else is free (local model and cache hits).
"""
import argparse
import json
import statistics
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from gateway_auth import headers

p = argparse.ArgumentParser()
p.add_argument("--url", default="http://localhost:8080")
p.add_argument("--paid", type=int, default=12, help="parallel requests in the budget test")
args = p.parse_args()


def call(method, path, body=None, key=None, **extra):
    h = headers(path, **extra)
    if key is not None:
        h["Authorization"] = "Bearer " + key
    req = urllib.request.Request(args.url + path, json.dumps(body).encode() if body is not None else None, h, method=method)
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.status, json.loads(r.read()), r.headers, (time.perf_counter() - start) * 1000
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read()), e.headers, (time.perf_counter() - start) * 1000


def chat(key, prompt, model="llama3.2:1b", **extra):
    return call("POST", "/v1/chat/completions", {"model": model, "max_tokens": 200, "temperature": 0,
                "messages": [{"role": "user", "content": prompt}]}, key, **extra)


created = []


def new_key(**limits):
    status, k, _, _ = call("POST", "/admin/keys", {"name": "limits-demo", **limits})
    assert status == 201, k
    created.append(k["id"])
    return k["key"]


try:
    print("no key:", chat("", "hi")[0], "| wrong key:", chat("llmg_" + "x" * 43, "hi")[0], "| admin without admin key:",
          call("GET", "/admin/keys", key="nope")[0])
    prompt = "Name one ocean. " + uuid.uuid4().hex
    free = new_key()
    chat(free, prompt)
    time.sleep(1)  # the answer is cached in the background

    limited = new_key(rpm=50)
    start = time.perf_counter()
    with ThreadPoolExecutor(100) as pool:
        rs = list(pool.map(lambda _: chat(limited, prompt), range(300)))
    took = time.perf_counter() - start
    print(f"rpm=50, 300 parallel requests in {took:.1f} s: {dict(Counter(r[0] for r in rs))}"
          f" (expected about {50 + int(took * 50 / 60)} x 200); Retry-After: {next(r[2]['Retry-After'] for r in rs if r[0] == 429)} s")

    generous = new_key(rpm=1_000_000, tpm=100_000_000, monthlyBudgetUsd=100)
    times = {"no limits": [], "all limits": []}
    for _ in range(200):  # alternating, so both see the same conditions
        times["no limits"].append(chat(free, prompt)[3])
        times["all limits"].append(chat(generous, prompt)[3])
    print("cache hit latency, ms:", {k: {"p50": round(statistics.median(v), 1), "p95": round(sorted(v)[189], 1)} for k, v in times.items()})

    budget = 0.0005
    poor = new_key(monthlyBudgetUsd=budget)
    with ThreadPoolExecutor(args.paid) as pool:
        rs = list(pool.map(lambda i: chat(poor, f"Say the number {i}. {uuid.uuid4().hex}", "gpt-oss-20b", **{"X-LLMGate-Cache": "off"}),
                           range(args.paid)))
    time.sleep(1)
    spent = call("GET", "/v1/usage", key=poor)[1]["usage"]
    print(f"budget ${budget}, {args.paid} parallel paid requests: {dict(Counter(r[0] for r in rs))}, models {dict(Counter(r[2]['X-LLMGate-Model'] for r in rs if r[0] == 200))}")
    print(f"  answers cost ${sum(float(r[2]['X-LLMGate-Cost-USD'] or 0) for r in rs if r[0] == 200):.8f}; recorded for the key: ${spent['spentUsd']:.8f}")
    print("  refusal:", next((r[1]["error"]["code"] for r in rs if r[0] == 429), None))
finally:
    for id_ in created:
        call("DELETE", f"/admin/keys/{id_}")
