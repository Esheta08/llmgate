"""
Proves LLMGate is a drop-in replacement: the official OpenAI SDK talks to it
with nothing changed except base_url.

    pip install openai
    python scripts/openai_sdk_smoke_test.py
"""
import os
import time

from openai import OpenAI, NotFoundError

from gateway_auth import api_key

client = OpenAI(
    base_url=os.getenv("LLMGATE_URL", "http://localhost:8080/v1"),
    api_key=api_key(),  # sent as "Authorization: Bearer ..."
)
model = os.getenv("LLMGATE_MODEL", "llama3.2:1b")  # try gpt-oss-20b, gemini-flash-lite

print("models:", [m.id for m in client.models.list().data])

start = time.perf_counter()
reply = client.chat.completions.create(
    model=model,
    messages=[
        {"role": "system", "content": "Answer in one short sentence."},
        {"role": "user", "content": "What does an API gateway do?"},
    ],
    temperature=0,
    # Reasoning models (gpt-oss, Gemini) spend part of this on hidden thinking; too low gives an empty answer.
    max_tokens=300,
)
elapsed = time.perf_counter() - start
print(f"answer ({elapsed:.2f}s, finish_reason={reply.choices[0].finish_reason}):", reply.choices[0].message.content)
print("usage:", reply.usage)

try:
    client.chat.completions.create(model="no-such-model", messages=[{"role": "user", "content": "hi"}])
except NotFoundError as e:
    print("unknown model -> NotFoundError, as with OpenAI:", e.status_code)
