"""
Picks the semantic cache's similarity threshold from data instead of a guess.

Run it with --suffix to see how shared boilerplate shifts every score (it does, a lot), e.g.
    python scripts/cache_threshold_eval.py --suffix " Answer in at most two sentences."

Two sets of question pairs:
  same      - paraphrases: one cached answer is right for both (a hit is good)
  different - look alike but need a different answer (a hit is a WRONG answer served)
For each threshold it prints how many paraphrases would hit (recall) and how many
different-question pairs would wrongly hit (false hits). A false hit is much worse than a miss:
a miss costs one model call, a false hit gives the user someone else's answer.

    python scripts/cache_threshold_eval.py            # uses Ollama's nomic-embed-text on localhost

Embeds exactly as the gateway does (same model and "search_query: " prefix). Standard library only.
"""
import argparse
import json
import math
import re
import urllib.request

p = argparse.ArgumentParser()
p.add_argument("--ollama", default="http://localhost:11434")
p.add_argument("--model", default="nomic-embed-text")
p.add_argument("--prefix", default="search_query: ")
p.add_argument("--suffix", default="", help='appended to every prompt, e.g. " Answer in two sentences."')
args = p.parse_args()

SAME = [
    ("What is a circuit breaker in software?", "Explain the circuit breaker pattern in software."),
    ("How do I reverse a list in Python?", "What's the way to reverse a Python list?"),
    ("What is the capital of France?", "Which city is France's capital?"),
    ("Explain what Docker is.", "What is Docker and what is it used for?"),
    ("How does HTTPS work?", "Explain how HTTPS works."),
    ("What is the difference between TCP and UDP?", "TCP vs UDP: what's the difference?"),
    ("Give me a recipe for pancakes.", "How do I make pancakes?"),
    ("What does idempotent mean in APIs?", "Define idempotency for an API."),
    ("How many days are in a leap year?", "Number of days in a leap year?"),
    ("What is Kubernetes?", "Can you explain what Kubernetes is?"),
    ("Summarize the causes of World War 1.", "What caused World War I? Give a summary."),
    ("How do I center a div in CSS?", "CSS: how to center a div?"),
    ("What is the boiling point of water?", "At what temperature does water boil?"),
    ("Write a haiku about autumn.", "Compose a haiku on the theme of autumn."),
    ("What is a vector database?", "Explain vector databases."),
    ("How do I undo the last git commit?", "How can I revert my most recent commit in git?"),
    ("What is the speed of light?", "How fast does light travel?"),
    ("Why is the sky blue?", "What makes the sky look blue?"),
    ("What is p95 latency?", "Explain what p95 latency means."),
    ("How do vaccines work?", "Explain how vaccines work in the body."),
    ("What's the time complexity of binary search?", "Binary search: what is its time complexity?"),
    ("Translate 'good morning' into Spanish.", "How do you say 'good morning' in Spanish?"),
    ("What is the GDP of India?", "How big is India's GDP?"),
    ("What is exponential backoff?", "Explain exponential backoff."),
]
DIFFERENT = [
    ("How do I reverse a list in Python?", "How do I sort a list in Python?"),
    ("What is the capital of France?", "What is the capital of Germany?"),
    ("What is the difference between TCP and UDP?", "What is the difference between HTTP and HTTPS?"),
    ("How do I make pancakes?", "How do I make waffles?"),
    ("How many days are in a leap year?", "How many days are in February?"),
    ("Convert 100 USD to INR.", "Convert 100 EUR to INR."),
    ("What is the boiling point of water?", "What is the freezing point of water?"),
    ("Write a haiku about autumn.", "Write a haiku about spring."),
    ("How do I undo the last git commit?", "How do I undo the last git push?"),
    ("What is the time complexity of binary search?", "What is the time complexity of quicksort?"),
    ("Translate 'good morning' into Spanish.", "Translate 'good morning' into French."),
    ("What is the GDP of India?", "What is the population of India?"),
    ("Is 17 a prime number?", "Is 21 a prime number?"),
    ("Who wrote Hamlet?", "Who wrote Macbeth?"),
    ("How do I install Python on Windows?", "How do I install Python on macOS?"),
    ("What is 15% of 200?", "What is 20% of 200?"),
    ("Explain what Docker is.", "Explain what Kubernetes is."),
    ("How do I center a div in CSS?", "How do I center text in CSS?"),
    ("What is p95 latency?", "What is p99 latency?"),
    ("How do I read a file in Java?", "How do I write a file in Java?"),
    ("What is the speed of light?", "What is the speed of sound?"),
    ("Recommend a book about history.", "Recommend a book about science."),
    ("What year did World War 1 start?", "What year did World War 2 start?"),
    ("What is a SQL inner join?", "What is a SQL left join?"),
]


def guard_key(text):
    """Same rule as the gateway's PromptGuard: numbers, quoted text and names must match exactly.
    A "name" is a word with a capital letter, except a sentence's ordinary first word ("What", "Explain")."""
    key = set(re.findall(r"\d+(?:[.,]\d+)*", text))
    key |= {q.lower() for q in re.findall(r"[\"'\u2018\u201c]([^\"'\u2019\u201d]{1,80})[\"'\u2019\u201d]", text)}
    for m in re.finditer(r"[^\W\d_][\w'-]*", text):
        w = m.group()
        if not any(c.isupper() for c in w) or w == "I":
            continue
        start = m.start() == 0 or re.search(r"[.?!:]\s*$", text[:m.start()])
        if start and w[1:] == w[1:].lower():
            continue  # ordinary capitalised first word
        w = re.sub(r"['\u2019]s$", "", w)  # France's -> France
        if len(w) > 2 and w[-1] == "s" and w[:-1].isupper():
            w = w[:-1]  # APIs -> API
        key.add(w.lower())
    return frozenset(key)


STOP = set(("a an the is are was were be been being do does did i you your my me we our it its this that these those "
             "of in on at to for from by with about as into than then and or but if so what which who whom whose why how "
             "when where can could should would will shall may might must please tell give explain define describe whats "
             "there way vs versus between many much number some any just like").split())


def content_words(text):
    out = set()
    for w in re.findall(r"[a-z0-9]+", re.sub(r"['\u2019]s\b", "", text.lower())):
        if w in STOP:
            continue
        if len(w) > 4 and w.endswith("ies"):
            w = w[:-3] + "y"
        elif len(w) > 3 and w.endswith("s") and not w.endswith("ss"):
            w = w[:-1]
        if len(w) > 5 and w.endswith("ing"):
            w = w[:-3]
        elif len(w) > 4 and w.endswith("ed"):
            w = w[:-2]
        out.add(w)
    return out


def word_swap(a, b):
    """Same rule as PromptGuard.isWordSwap: each side has 1-2 content words the other lacks."""
    ca, cb = content_words(a), content_words(b)
    same = lambda w, v: len(w) >= 6 and len(v) >= 6 and w[:6] == v[:6]  # "difference"/"different"
    x = {w for w in ca - cb if not any(same(w, v) for v in cb)}
    y = {w for w in cb - ca if not any(same(w, v) for v in ca)}
    return 1 <= len(x) <= 2 and 1 <= len(y) <= 2


def embed(texts):
    body = json.dumps({"model": args.model, "input": [args.prefix + t + args.suffix for t in texts]}).encode()
    req = urllib.request.Request(args.ollama + "/api/embed", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())["embeddings"]


def cos(a, b):
    return sum(x * y for x, y in zip(a, b)) / (math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b)))


def scores(pairs):
    """(similarity, passes the guard) per pair, by similarity."""
    v = embed([t for pair in pairs for t in pair])
    return sorted((cos(v[2 * i], v[2 * i + 1]), guard_key(a) == guard_key(b) and not word_swap(a, b))
                  for i, (a, b) in enumerate(pairs))


same_g, diff_g = scores(SAME), scores(DIFFERENT)
same, diff = [s for s, _ in same_g], [s for s, _ in diff_g]
print(f"paraphrases      : min {same[0]:.3f}  median {same[len(same) // 2]:.3f}  max {same[-1]:.3f}")
print(f"different answers: min {diff[0]:.3f}  median {diff[len(diff) // 2]:.3f}  max {diff[-1]:.3f}\n")
n = len(SAME)
print(f"{'':9}  {'similarity only':^27}  {'similarity + guards':^27}")
print(f"{'threshold':>9}  {'paraphrase hits':>16} {'false hits':>10}  {'paraphrase hits':>16} {'false hits':>10}")
for t in [0.80, 0.84, 0.86, 0.88, 0.90, 0.92, 0.94, 0.96]:
    hit, bad = sum(s >= t for s in same), sum(s >= t for s in diff)
    ghit, gbad = sum(s >= t and ok for s, ok in same_g), sum(s >= t and ok for s, ok in diff_g)
    print(f"{t:9.2f}  {hit:7d}/{n} ({100 * hit / n:3.0f}%) {bad:6d}/{len(diff)}   "
          f"{ghit:7d}/{n} ({100 * ghit / n:3.0f}%) {gbad:6d}/{len(diff)}")
for label, rows in [("similarity only", diff_g), ("passing the guards", [(s, ok) for s, ok in diff_g if ok])]:
    top = max((s for s, _ in rows), default=0)
    print(f"Highest-scoring different-answer pair, {label}: {top:.3f}")
