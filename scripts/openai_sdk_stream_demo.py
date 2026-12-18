"""
Streams an answer token by token through LLMGate with the official OpenAI SDK,
and measures time to first token (TTFT), which is what users feel as "speed".

    pip install openai
    LLMGATE_MODEL=gpt-oss-20b python scripts/openai_sdk_stream_demo.py
"""
import os
import sys
import time

from openai import OpenAI

from gateway_auth import api_key

client = OpenAI(base_url=os.getenv("LLMGATE_URL", "http://localhost:8080/v1"), api_key=api_key())
model = os.getenv("LLMGATE_MODEL", "llama3.2:1b")

start = time.perf_counter()
first = None
chunks = 0
usage = None
finish = None

stream = client.chat.completions.create(
    model=model,
    messages=[{"role": "user", "content": "In 3 short sentences, why stream LLM responses?"}],
    max_tokens=400,
    stream=True,
    stream_options={"include_usage": True},
)
for chunk in stream:
    if chunk.usage:
        usage = chunk.usage
    for choice in chunk.choices:
        if choice.delta.content:
            if first is None:
                first = time.perf_counter() - start
            chunks += 1
            sys.stdout.write(choice.delta.content)
            sys.stdout.flush()
        if choice.finish_reason:
            finish = choice.finish_reason
total = time.perf_counter() - start

print(f"\n\n[{model}] ttft={first:.2f}s total={total:.2f}s content_chunks={chunks} finish={finish}")
print(f"usage: {usage}")
