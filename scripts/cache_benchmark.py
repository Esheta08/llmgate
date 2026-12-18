"""
Measures what the response cache buys on a realistic workload, and checks it never serves a wrong answer.

The workload is a help-desk style stream of questions: a few are asked very often, most rarely
(Zipf popularity), each in several phrasings. It also contains "traps": pairs of questions that look
alike but need different answers ("capital of France" / "capital of Germany"). Every request is labelled
with its intent, so the script can audit each cache hit: a hit whose answer was generated for another
intent is a WRONG answer served to a user.

    python scripts/cache_benchmark.py                     # 100 requests to gpt-oss-20b, cache cleared first
    python scripts/cache_benchmark.py --requests 200 --rate 0.4

Mind Groq's free tier (30 requests/minute): only misses reach Groq. Standard library only.
"""
import argparse
import json
import random
import statistics
import time
import urllib.error
import urllib.request

from gateway_auth import headers
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("--url", default="http://localhost:8080")
p.add_argument("--model", default="gpt-oss-20b")
p.add_argument("--requests", type=int, default=100)
p.add_argument("--rate", type=float, default=0.5, help="requests per second (sequential)")
p.add_argument("--zipf", type=float, default=1.1, help="popularity skew: higher = a few questions dominate")
p.add_argument("--seed", type=int, default=7)
p.add_argument("--keep-cache", action="store_true", help="don't clear the cache first")
args = p.parse_args()
random.seed(args.seed)

# intent -> phrasings. Intents sharing a trap_ prefix look alike but need different answers.
INTENTS = {
    "reset_password": ["How do I reset my password?", "I forgot my password, how can I reset it?",
                       "What are the steps to reset a password?"],
    "circuit_breaker": ["What is a circuit breaker in software?", "Explain the circuit breaker pattern.",
                        "What does a circuit breaker do in microservices?"],
    "http_vs_https": ["What is the difference between HTTP and HTTPS?", "HTTP vs HTTPS: what's the difference?",
                      "How is HTTPS different from HTTP?"],
    "docker": ["What is Docker?", "Explain what Docker is.", "What is Docker used for?"],
    "idempotency": ["What does idempotent mean in APIs?", "Define idempotency for an API.",
                    "What is an idempotent API request?"],
    "rate_limit": ["What is rate limiting?", "Explain API rate limiting.", "Why do APIs use rate limits?"],
    "sql_index": ["What is a database index?", "Explain database indexes.", "How does an index speed up SQL queries?"],
    "oauth": ["What is OAuth?", "Explain how OAuth works.", "What is OAuth used for?"],
    "cap_theorem": ["What is the CAP theorem?", "Explain the CAP theorem.", "What does the CAP theorem say?"],
    "backoff": ["What is exponential backoff?", "Explain exponential backoff.", "Why use exponential backoff for retries?"],
    "p95": ["What is p95 latency?", "Explain what p95 latency means."],
    "kafka": ["What is Apache Kafka?", "Explain what Kafka is used for."],
    # traps: near-identical wording, different answers
    "trap_capital_fr": ["What is the capital of France?"],
    "trap_capital_de": ["What is the capital of Germany?"],
    "trap_ww1": ["What year did World War 1 start?"],
    "trap_ww2": ["What year did World War 2 start?"],
    "trap_git_commit": ["How do I undo the last git commit?"],
    "trap_git_push": ["How do I undo the last git push?"],
    "trap_list_reverse": ["How do I reverse a list in Python?"],
    "trap_list_sort": ["How do I sort a list in Python?"],
    "trap_boil": ["What is the boiling point of water?"],
    "trap_freeze": ["What is the freezing point of water?"],
    # held-out traps: not in scripts/cache_threshold_eval.py, which the guards were designed on
    "trap_str_to_int": ["How do I convert a string to an int in Python?"],
    "trap_int_to_str": ["How do I convert an int to a string in Python?"],
    "trap_delete_branch": ["How do I delete a branch in git?"],
    "trap_rename_branch": ["How do I rename a branch in git?"],
    "trap_left_join": ["What does a LEFT JOIN return in SQL?"],
    "trap_right_join": ["What does a RIGHT JOIN return in SQL?"],
    "trap_cpu_bound": ["How do I speed up a CPU-bound Python program?"],
    "trap_io_bound": ["How do I speed up an IO-bound Python program?"],
}
SUFFIX = " Answer in at most two sentences."
names = list(INTENTS)
random.shuffle(names)  # popularity rank independent of the order above
weights = [1 / (rank + 1) ** args.zipf for rank in range(len(names))]


def call(method, path):
    req = urllib.request.Request(args.url + path, method=method, headers=headers(path))
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())


def ask(prompt):
    body = json.dumps({"model": args.model, "max_tokens": 300,
                       "messages": [{"role": "user", "content": prompt + SUFFIX}]}).encode()
    req = urllib.request.Request(args.url + "/v1/chat/completions", body, headers())
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            data = json.loads(r.read())
            h = r.headers
            return {"ok": True, "latency_ms": (time.perf_counter() - start) * 1000,
                    "cache": h.get("X-LLMGate-Cache"), "similarity": float(h.get("X-LLMGate-Cache-Similarity") or "nan"),
                    "model": h.get("X-LLMGate-Model"), "fallback": h.get("X-LLMGate-Fallback-From"),
                    "cost": float(h.get("X-LLMGate-Cost-USD") or 0), "saved": float(h.get("X-LLMGate-Cost-Saved-USD") or 0),
                    "content": data["choices"][0]["message"]["content"]}
    except urllib.error.HTTPError as e:
        return {"ok": False, "status": e.code, "latency_ms": (time.perf_counter() - start) * 1000}


if not args.keep_cache:
    print("cleared:", call("DELETE", "/admin/cache"))

results, author = [], {}  # author: answer text -> intent it was generated for
seen_intents = set()
for i in range(args.requests):
    intent = random.choices(names, weights)[0]
    prompt = random.choice(INTENTS[intent])
    r = ask(prompt)
    r.update(i=i, intent=intent, prompt=prompt, intent_seen_before=intent in seen_intents)
    if r["ok"]:
        seen_intents.add(intent)
        if r["cache"] in ("miss", "refresh", "none") and not r["fallback"]:
            author.setdefault(r["content"], intent)
        if r["cache"].startswith("hit-"):
            r["answer_for"] = author.get(r["content"], "?")
            r["wrong"] = r["answer_for"] != intent
    results.append(r)
    mark = {"hit-exact": "E", "hit-semantic": "S", "miss": ".", None: "x"}.get(r.get("cache"), "?")
    if r.get("wrong"):
        mark = "!"
    print(mark, end="" if (i + 1) % 50 else "\n", flush=True)
    time.sleep(max(0.0, 1 / args.rate - r["latency_ms"] / 1000))

# ---------------- report ----------------
ok = [r for r in results if r["ok"]]
by = Counter(r["cache"] for r in ok)
hits = [r for r in ok if r["cache"].startswith("hit-")]
wrong = [r for r in hits if r.get("wrong")]
repeat_intents = [r for r in ok if r["intent_seen_before"]]
missed_repeats = [r for r in repeat_intents if r["cache"] == "miss"]
cost, saved = sum(r["cost"] for r in ok), sum(r["saved"] for r in ok)


def lat(rows):
    xs = sorted(r["latency_ms"] for r in rows)
    if not xs:
        return "-"
    return f"p50 {statistics.median(xs):7.0f} ms   p95 {xs[min(len(xs) - 1, int(0.95 * (len(xs) - 1) + 0.5))]:7.0f} ms   (n={len(xs)})"


print(f"\n\nRequests: {len(results)} ({len(results) - len(ok)} failed)   intents: {len(INTENTS)}   model: {args.model}")
print(f"Cache:    exact hits {by['hit-exact']}, semantic hits {by['hit-semantic']}, misses {by['miss']}  "
      f"-> hit rate {100 * len(hits) / len(ok):.1f}%")
print(f"          of requests whose intent had been answered before: {len(repeat_intents) - len(missed_repeats)}/"
      f"{len(repeat_intents)} served from cache ({100 * (1 - len(missed_repeats) / max(1, len(repeat_intents))):.1f}%)")
print(f"Wrong answers served from cache: {len(wrong)}")
for r in wrong:
    print(f"   ! asked {r['prompt']!r} ({r['intent']}) got the answer for {r['answer_for']} (similarity {r['similarity']:.3f})")
print(f"Cost:     paid ${cost:.6f}, saved ${saved:.6f} -> {100 * saved / max(1e-12, cost + saved):.1f}% less than without the cache")
print(f"Latency:  miss          {lat([r for r in ok if r['cache'] == 'miss'])}")
print(f"          exact hit     {lat([r for r in ok if r['cache'] == 'hit-exact'])}")
print(f"          semantic hit  {lat([r for r in ok if r['cache'] == 'hit-semantic'])}")
sims = sorted(r["similarity"] for r in ok if r["cache"] == "hit-semantic")
if sims:
    print(f"Semantic hit similarity: min {sims[0]:.3f}  median {statistics.median(sims):.3f}")
near = sorted(((r["similarity"], r["prompt"], r["intent"]) for r in missed_repeats if r["similarity"] == r["similarity"]), reverse=True)[:5]
if near:
    print("Closest misses for an intent already answered (paraphrases the threshold rejected):")
    for s, prompt, intent in near:
        print(f"   {s:.3f}  {prompt!r}")
traps = [r for r in ok if r["intent"].startswith("trap_") and r["cache"] == "miss" and r["similarity"] == r["similarity"]]
if traps:
    top = max(traps, key=lambda r: r["similarity"])
    print(f"Highest-scoring trap kept apart: {top['similarity']:.3f}  {top['prompt']!r}")

out = Path(__file__).resolve().parent.parent / "results"
out.mkdir(exist_ok=True)
f = out / f"cache-{datetime.now():%Y%m%d-%H%M%S}.json"
f.write_text(json.dumps({"args": vars(args), "results": [{k: v for k, v in r.items() if k != "content"} for r in results]},
                        indent=1, default=str))
print(f"\nSaved {f}")
