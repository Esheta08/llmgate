"""
Compares ways of choosing a model, offline, on the stored answers (no API calls; needs Ollama for embeddings).
Anything tunable is tuned on the dev half only (leave-one-out for the nearest-neighbour router). The test
half is for scoring.

    python eval/compare_routers.py
"""
import json
import math
import re
import urllib.request
from pathlib import Path

HERE = Path(__file__).parent
S, M, L = "llama3.2:1b", "gpt-oss-20b", "gpt-oss-120b"
items = json.loads((HERE / "routing_set.json").read_text())
A = json.loads((HERE / "answers.json").read_text())
dev, test = [[i for i in items if i["split"] == s] for s in ("dev", "test")]


def embed(texts):
    req = urllib.request.Request("http://localhost:11434/api/embed", json.dumps(
        {"model": "nomic-embed-text", "input": ["search_query: " + t for t in texts]}).encode(), {"Content-Type": "application/json"})
    return json.loads(urllib.request.urlopen(req, timeout=120).read())["embeddings"]


V = {i["id"]: v for i, v in zip(items, embed([i["prompt"] for i in items]))}
cos = lambda a, b: sum(x * y for x, y in zip(a, b)) / math.sqrt(sum(x * x for x in a) * sum(y * y for y in b))


def p_right(item, model, k):
    """Share of the k most similar dev prompts (never itself) that the model got right, weighted by similarity."""
    near = sorted(((cos(V[item["id"]], V[d["id"]]), A[model][d["id"]]["ok"]) for d in dev if d["id"] != item["id"]), reverse=True)[:k]
    return sum(s * ok for s, ok in near) / sum(s for s, _ in near)


def knn(k, t_small, t_medium):
    return lambda i: S if p_right(i, S, k) >= t_small else M if p_right(i, M, k) >= t_medium else L


def length(n):
    return lambda i: S if len(i["prompt"].split()) <= n else M


def empty(a):
    """Cut off before writing anything visible: a reasoning model that used its whole token budget thinking."""
    return a["finish"] == "length" and not a.get("text", a["got"]).strip()


def answer(model, item_id, escalate):
    a = A[model][item_id]
    if escalate and model != L and empty(a):  # the failed call is paid for, and waited for, too
        b = A[L][item_id]
        return {**b, "cost_usd": a["cost_usd"] + b["cost_usd"], "latency_ms": a["latency_ms"] + b["latency_ms"]}
    return a


def score(route, rows, escalate=False):
    picks = {i["id"]: route(i) for i in rows}
    got = [answer(m, i, escalate) for i, m in picks.items()]
    n = len(rows)
    share = [sum(m == x for m in picks.values()) for x in (S, M, L)]
    lat = sorted(g["latency_ms"] for g in got)
    return sum(g["ok"] for g in got), n, sum(g["cost_usd"] for g in got) / n, share, lat[n // 2], lat[int(.95 * (n - 1))], picks


def oracle(i):
    return next((m for m in (S, M, L) if A[m][i["id"]]["ok"]), S)


if __name__ == "__main__":
    # tune on dev: most right answers first, then cheapest
    best = lambda opts: min(opts, key=lambda o: (-score(o[1], dev)[0], score(o[1], dev)[2]))
    ln, lr = best([(n, length(n)) for n in (5, 8, 10, 12, 15, 20, 30, 200)])
    kn, kr = best([((k, a, b), knn(k, a, b)) for k in (3, 5, 7) for a in (.6, .7, .8, .9, .99) for b in (.5, .6, .7, .8, .9, .99)])
    print(f"tuned on dev: length<={ln} words -> small; kNN k={kn[0]}, small if P>={kn[1]}, medium if P>={kn[2]}\n")
    print(f"{'':24}{'dev right':>10}{'test right':>12}{'test cost':>12}{'vs large':>10}{'S/M/L (test)':>15}{'p50':>7}{'p95':>8}")
    ref = score(lambda i: L, test)[2]
    routers = [("always small", lambda i: S), ("always medium", lambda i: M), ("always large", lambda i: L),
               ("prompt length", lr), ("kNN on embeddings", kr), ("oracle (perfect)", oracle)]
    small_or_medium = lambda k, t: lambda i: S if p_right(i, S, k) >= t else M
    sn, sr = best([((k, t), small_or_medium(k, t)) for k in (3, 5, 7) for t in (.6, .7, .8, .9, .99)])
    print(f"(small-or-medium kNN tuned on dev: k={sn[0]}, small if P>={sn[1]})")
    routers = [(n, r, False) for n, r in routers] + [
        ("medium + escalate", lambda i: M, True), ("kNN S/M + escalate", sr, True), ("kNN S/M/L + escalate", kr, True)]
    for name, r, esc in routers:
        d, t = score(r, dev, esc), score(r, test, esc)
        print(f"{name:24}{d[0]:>7}/{d[1]}{t[0]:>9}/{t[1]}{t[2]:>12.7f}{100 * (t[2] / ref - 1):>9.0f}%{'/'.join(map(str, t[3])):>15}{t[4]:>7}{t[5]:>8}")
    print("escalations:", [i["id"] for i in items if empty(A[M][i["id"]])], "from medium;",
          [i["id"] for i in items if empty(A[S][i["id"]])], "from small")
    easy = [i["id"] for i in items if A[S][i["id"]]["ok"]]
    print(f"the {len(easy)} prompts small gets right cost ${sum(A[M][i]['cost_usd'] for i in easy):.6f} on medium,"
          f" {100 * sum(A[M][i]['cost_usd'] for i in easy) / sum(a['cost_usd'] for a in A[M].values()):.0f}% of medium's total")
    bad = [(i["id"], m) for i in test for m in [score(kr, [i])[6][i["id"]]] if not A[m][i["id"]]["ok"]]
    print("\nkNN mistakes on test:", bad)
