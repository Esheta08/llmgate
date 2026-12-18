"""
Asks every prompt in eval/routing_set.json of each candidate model once and stores the graded answers in
eval/answers.json. Routing methods are then compared offline on that file (eval/compare_routers.py), so
trying another router costs no API calls. Resumable: finished answers are kept, so a daily quota running
out only means running it again later.

    python eval/collect_answers.py --url http://localhost:8081
"""
import argparse
import json
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "scripts"))
from gateway_auth import headers  # noqa: E402
# The format rule is in the system message, so the user message (what a router looks at) stays natural.
SYSTEM = "Solve the task. End your reply with one line in exactly this form: ANSWER: <only the final answer>"


# Found by reading every answer credited to the small model: the sentence contains the right word by accident.
OVERRIDES = {
    ("llama3.2:1b", "logic-2"): False,  # "tallest to shortest is: Raj, Sam, Tom, Lee": wrong order
    ("llama3.2:1b", "logic-3"): False,  # "the Mixed box must actually be labelled Bananas"
}


def norm(s):
    s = re.sub(r"\\[a-z]+|[`*$\"'\\]", "", s.lower().replace("\u202f", " ").replace("\u2011", "-"))
    return re.sub(r"\s+", " ", re.sub(r"(?<=\d),(?=\d{3}\b)", "", s)).strip(" .")


def grade(text, answers):
    """
    Grades the answer, not the formatting. Looks at what follows the last "ANSWER:", or at the last line if
    the model didn't write one. An exact match is right. So is a sentence that states the accepted answer
    ("The plural of mouse is mice"), as long as the answer is the last number in it (for numeric answers)
    and the sentence has no negation.
    """
    found = [f for f in re.findall(r"ANSWER:\**[ \t]*([^\n]+)", text or "", re.I) if f.strip(" *")]
    raw = (found[-1] if found else ((text or "").strip().splitlines() or [""])[-1]).strip()
    got = norm(re.sub(r"(?i)answer:", "", raw))
    for a in answers:
        if a.startswith("exact:"):
            if re.search(rf"\b{a[6:]}\b", raw):
                return True, raw[:200]
            continue
        want = norm(a)
        if got == want:
            return True, raw[:200]
        stated = re.search(rf"(?<![\w.]){re.escape(want)}(?![\w]|\.\d)", got) and not re.search(r"\b(not|no|neither)\b", got)
        if stated and want.isdigit():
            stated = re.findall(r"\d+(?:\.\d+)?", got)[-1] == want
        if stated and (len(want) > 1 or want.isdigit() or got.endswith(" " + want)):
            return True, raw[:200]
    return False, raw[:200]


def ask(url, model, prompt, max_tokens=2000):
    body = {"model": model, "temperature": 0, "max_tokens": max_tokens,
            "messages": [{"role": "system", "content": SYSTEM}, {"role": "user", "content": prompt}]}
    req = urllib.request.Request(url + "/v1/chat/completions", json.dumps(body).encode(),
                                 headers(**{"X-LLMGate-Cache": "off", "X-LLMGate-Fallback": "off"}))
    with urllib.request.urlopen(req, timeout=180) as r:
        d, h = json.loads(r.read()), r.headers
    c = d["choices"][0]
    return {"text": c["message"]["content"], "finish": c["finish_reason"], "latency_ms": int(h["X-LLMGate-Latency-Ms"]),
            "cost_usd": float(h.get("X-LLMGate-Cost-USD") or 0), "in": d["usage"]["prompt_tokens"],
            "out": d["usage"]["completion_tokens"], "model": h["X-LLMGate-Model"], "headers": dict(h)}


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://localhost:8080")
    p.add_argument("--models", default="llama3.2:1b=0,gemini-flash-lite=6,gpt-oss-20b=10,gpt-oss-120b=10", help="model=seconds between calls")
    args = p.parse_args()
    items = json.loads((HERE / "routing_set.json").read_text())
    store = HERE / "answers.json"
    data = json.loads(store.read_text()) if store.exists() else {}
    lock = threading.Lock()
    for m, rows in data.items():  # regrade what is stored, so a grader fix needs no new calls
        for it in items:
            if it["id"] in rows:
                r = rows[it["id"]]
                r["ok"], r["got"] = grade(r.get("text", r["got"]), it["answers"])
                r["ok"] = OVERRIDES.get((m, it["id"]), r["ok"])

    def run(model, gap):
        failures = 0
        for it in items:
            if it["id"] in data.get(model, {}):
                continue
            start = time.time()
            while True:
                try:
                    r = ask(args.url, model, it["prompt"])
                    break
                except urllib.error.HTTPError as e:
                    failures += 1
                    print(f"  {model} {it['id']}: HTTP {e.code}, waiting", flush=True)
                    if failures > 8:
                        print(f"  {model}: giving up for now; run again to resume", flush=True)
                        return
                    time.sleep(65)
            ok, got = grade(r["text"], it["answers"])
            with lock:
                data.setdefault(model, {})[it["id"]] = {"ok": ok, "got": got, **{k: r[k] for k in ("text", "finish", "latency_ms", "cost_usd", "in", "out")}}
                store.write_text(json.dumps(data, indent=1, ensure_ascii=False))
            time.sleep(max(0, gap - (time.time() - start)))

    store.write_text(json.dumps(data, indent=1, ensure_ascii=False))
    threads = [threading.Thread(target=run, args=(m.rsplit("=", 1)[0], float(m.rsplit("=", 1)[1]))) for m in args.models.split(",")]
    [t.start() for t in threads]
    [t.join() for t in threads]
    cats = list(dict.fromkeys(i["category"] for i in items))
    print(f"\n{'category':9}" + "".join(f"{m:>15}" for m in data))
    for c in cats + ["ALL"]:
        ids = [i["id"] for i in items if c in (i["category"], "ALL")]
        print(f"{c:9}" + "".join(f"{sum(data[m][i]['ok'] for i in ids if i in data[m]):>11}/{sum(i in data[m] for i in ids):<3}" for m in data))
    for m, rows in data.items():
        print(f"{m}: ${sum(r['cost_usd'] for r in rows.values()):.6f}, median {sorted(r['latency_ms'] for r in rows.values())[len(rows) // 2]} ms,",
              "wrong:", [(i, r["got"][:40], r["finish"]) for i, r in rows.items() if not r["ok"]])
