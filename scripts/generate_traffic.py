"""
Sends a realistic mix of requests through LLMGate so the Grafana dashboard has data:
several models, streaming and not, some unknown models (404) and some clients that hang up mid-stream.

    python scripts/generate_traffic.py            # 60 requests
    python scripts/generate_traffic.py 200 4      # 200 requests, 4 at a time

Standard library only. Mind free-tier limits: Groq allows about 30 requests per minute per model.
"""
import json
import random
import sys
import time
import urllib.error
import urllib.request

from gateway_auth import headers
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

URL = "http://localhost:8080/v1/chat/completions"
TOTAL = int(sys.argv[1]) if len(sys.argv) > 1 else 60
WORKERS = int(sys.argv[2]) if len(sys.argv) > 2 else 3

# (model, weight): mostly the fast cloud models, some local, a few mistakes.
MODELS = [("gpt-oss-20b", 35), ("gemini-flash-lite", 25), ("gpt-oss-120b", 15), ("llama3.2:1b", 10),
          ("gemini-flash", 5), ("gpt-5-turbo-typo", 5)]
QUESTIONS = ["What is a circuit breaker?", "Explain backpressure in one paragraph.", "What is p95 latency?",
             "Why cache LLM responses?", "What is a token bucket?", "Define idempotency.",
             "How does TCP slow start work?", "What is a vector embedding?"]


def one(i):
    model = random.choices([m for m, _ in MODELS], [w for _, w in MODELS])[0]
    stream = random.random() < 0.5
    hang_up = stream and random.random() < 0.1
    body = {"model": model, "stream": stream, "max_tokens": 300,
            "messages": [{"role": "user", "content": random.choice(QUESTIONS) + " Answer briefly."}]}
    req = urllib.request.Request(URL, json.dumps(body).encode(), headers())
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            if hang_up:
                resp.read(200)  # read a little, then close: the gateway should log client_disconnect
                return f"{model} disconnect"
            resp.read()
            return f"{model} {resp.status}"
    except urllib.error.HTTPError as e:
        return f"{model} {e.code}"
    except Exception as e:  # timeouts, connection errors
        return f"{model} {type(e).__name__}"


start = time.time()
with ThreadPoolExecutor(WORKERS) as pool:
    results = Counter()
    for n, r in enumerate(pool.map(one, range(TOTAL)), 1):
        results[r] += 1
        if n % 10 == 0:
            print(f"{n}/{TOTAL} sent")
print(f"\n{TOTAL} requests in {time.time() - start:.0f}s")
for k, v in sorted(results.items()):
    print(f"  {v:4d}  {k}")
