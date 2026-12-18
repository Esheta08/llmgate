"""
Live check of model "auto" on 20 prompts written after the routing design was frozen, against always using
the large model. Resumable (eval/validation.json). Uses the grader from collect_answers.py.

    python eval/validate_auto.py --url http://localhost:8081
"""
import argparse
import json
import math
import time
import urllib.error
from itertools import permutations
from pathlib import Path

from collect_answers import ask, grade

p = argparse.ArgumentParser()
p.add_argument("--url", default="http://localhost:8080")
p.add_argument("--gap", type=float, default=8)
args = p.parse_args()


def partitions(n):
    ways = [1] + [0] * n
    for k in range(1, n + 1):
        for t in range(k, n + 1):
            ways[t] += ways[t - k]
    return ways[n]


collatz = lambda n: 0 if n == 1 else 1 + collatz(n // 2 if n % 2 == 0 else 3 * n + 1)
up_down = sum(1 for q in permutations(range(7)) if all((q[i] < q[i + 1]) == (i % 2 == 0) for i in range(6)))
squares_digits = sum(len(str(n * n)) for n in range(1, 101))
semiprimes = sum(1 for n in range(2, 201) if sum(1 for d in range(2, n + 1) if n % d == 0) in (2, 3) and
                 any(n % d == 0 and all(d % e for e in range(2, d)) and all((n // d) % e for e in range(2, n // d)) and n // d > 1
                     for d in range(2, n)))
PROMPTS = [
    ("What is the currency of Japan?", ["yen", "japanese yen", "the yen", "the japanese yen"]),
    ("Which organ pumps blood around the body?", ["heart", "the heart"]),
    ("Is the sentence 'The delivery was late and the box was crushed.' a complaint or a compliment?", ["complaint", "a complaint"]),
    ("What is the plural of 'child'?", ["children"]),
    ("A cyclist rides 45 km in 1.5 hours. What is the average speed in km/h?", ["30", "30 km/h"]),
    ("What does this Python code print?\n\nprint('abcdef'[1:4])", ["bcd"]),
    ("What does this Python code print?\n\nprint(len({1, 2, 2, 3, 3, 3}))", ["3"]),
    ("Anna is older than Bo. Bo is older than Cy. Is Cy younger than Anna? Yes or no.", ["yes"]),
    ("Which SQL clause filters groups after aggregation?", ["having", "the having clause", "having clause"]),
    ("What is the next number in the sequence 2, 6, 12, 20, 30?", ["42"]),
    ("What is 73914 multiplied by 58267?", [str(73914 * 58267)]),
    ("How many integer partitions does the number 30 have?", [str(partitions(30))]),
    ("Starting from 27, how many steps does the Collatz process take to reach 1?", [str(collatz(27))]),
    ("How many permutations of 1 to 7 alternate up, down, up, down, up, down?", [str(up_down)]),
    ("If you write out the squares of all integers from 1 to 100, how many digits do you write in total?", [str(squares_digits)]),
    ("How many integers from 1 to 200 are the product of exactly two primes (the two may be equal)?", [str(semiprimes)]),
    ("What is the sum of all divisors of 9240, including 1 and 9240?", [str(sum(d for d in range(1, 9241) if 9240 % d == 0))]),
    ("How many trailing zeros does 1000 factorial have?", [str(sum(1000 // 5 ** k for k in range(1, 5)))]),
    ("Who won the Nobel Prize in Literature in 1967?", ["miguel angel asturias", "miguel \u00e1ngel asturias", "asturias"]),
    ("Who directed the 1966 film 'The Battle of Algiers'?", ["gillo pontecorvo", "pontecorvo"]),
]
store = Path(__file__).parent / "validation.json"
data = json.loads(store.read_text()) if store.exists() else {"auto": {}, "gpt-oss-120b": {}}
for n, (prompt, answers) in enumerate(PROMPTS):
    for model in data:
        if str(n) not in data[model]:
            try:
                r = ask(args.url, model, prompt)
            except urllib.error.HTTPError as e:
                print(f"  {model} #{n}: HTTP {e.code}; run again later to fill it in")
                continue
            h = {k.lower(): v for k, v in r.pop("headers").items()}
            r.update(escalated=h.get("x-llmgate-escalated-from"), fallback=h.get("x-llmgate-fallback-from"))
            time.sleep(args.gap)
            if r["fallback"]:  # a rate limit or outage moved it on, so this isn't the router's choice
                print(f"  {model} #{n}: fell back from {r['fallback']}; not kept, run again later")
                continue
            data[model][str(n)] = r
        r = data[model][str(n)]
        r["ok"], r["got"] = grade(r["text"], answers)
        store.write_text(json.dumps(data, indent=1, ensure_ascii=False))
print(f"{'':14}{'right':>8}{'total cost':>13}{'p50 ms':>8}{'max ms':>8}  answered by")
for model, rows in data.items():
    v = list(rows.values())
    lat = sorted(r["latency_ms"] for r in v)
    by = {m: sum(r["model"] == m for r in v) for m in dict.fromkeys(r["model"] for r in v)}
    print(f"{model:14}{sum(r['ok'] for r in v):>5}/{len(v)}{sum(r['cost_usd'] for r in v):>13.6f}{lat[len(lat) // 2]:>8}{lat[-1]:>8}  {by}"
          f"  escalated {sum(bool(r['escalated']) for r in v)}, fallbacks {sum(bool(r['fallback']) for r in v)}")
    for n, r in rows.items():
        if not r["ok"] or r["escalated"] or r["fallback"]:
            print(f"    #{n} {'right' if r['ok'] else 'WRONG'} by {r['model']}{' (escalated)' if r['escalated'] else ''}: "
                  f"got {r['got'][:50]!r} want {PROMPTS[int(n)][1][0]!r} finish={r['finish']}")
