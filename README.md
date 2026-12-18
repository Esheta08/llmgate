# LLMGate

A cost-aware LLM gateway with semantic caching and intelligent routing.

Apps send OpenAI-format requests to LLMGate instead of a provider; they change only their `base_url`.
The gateway decides whether to call a model at all (cache), which model and provider to use (routing),
what to do when a provider fails (retries, circuit breaker, fallback), whether the caller may spend more
(rate limits, budgets), and records cost, tokens and latency for every request.

## Status

| Phase | What | State |
|---|---|---|
| 0 | WebFlux skeleton, OpenAI-compatible API, Ollama adapter, Docker Compose | ✅ done |
| 1 | Provider adapters: Groq, Gemini; model catalog; cost per request | ✅ done |
| 2 | Streaming (SSE) for all providers | ✅ done |
| 3 | Observability: request log (R2DBC), Prometheus, Grafana | ✅ done |
| 4 | Reliability: retry, circuit breaker, fallback, chaos tests | ✅ done |
| 5 | Exact cache (Redis) + semantic cache (pgvector) | ✅ done |
| 6 | Smart routing: `model: "auto"` | ✅ done |
| 7 | API keys, token-bucket rate limits, budgets | ✅ done |
| 8 | PII redaction (optional) | |
| 9 | Load tests; AWS setup (tested locally, not deployed yet) | ✅ done |

## Run it

Needs Docker. For Groq and Gemini, copy `.env.example` to `.env` and add free keys from console.groq.com and aistudio.google.com. Without a key, that provider is simply turned off, and Ollama still works. The first start downloads the images and the `llama3.2:1b` model (~1.3 GB), so it takes a few minutes.

```bash
docker compose up -d --build --wait gateway redis postgres prometheus grafana
```

| What | Where |
|---|---|
| Gateway (OpenAI-compatible API) | http://localhost:8080/v1 |
| Grafana dashboard ("LLMGate overview") | http://localhost:3000. No login needed to view; use admin / admin to edit. |
| Prometheus | http://localhost:9090 |
| Postgres (`request_log`) | `docker compose exec postgres psql -U llmgate` |

The gateway needs an admin key in `.env` before it starts, as `LLMGATE_ADMIN_KEY` (make one with `openssl rand -hex 24`). Then create your first API key. This saves it in `.env` for the scripts:

```bash
python3 scripts/gateway_auth.py
```

Load both keys into your shell:

```bash
set -a; source .env; set +a
```

Then try it:

```bash
curl -s localhost:8080/v1/chat/completions -H "Authorization: Bearer $LLMGATE_API_KEY" -H 'Content-Type: application/json' \
  -d '{"model":"gpt-oss-20b","messages":[{"role":"user","content":"Say hi in 5 words"}]}'
```

Add `-i` to see the gateway's own headers:

| Header | Meaning |
|---|---|
| `X-LLMGate-Request-Id` | The request's row in `request_log` |
| `X-LLMGate-Provider`, `X-LLMGate-Model` | Who actually answered |
| `X-LLMGate-Fallback-From` | The model you asked for, if a fallback answered instead |
| `X-LLMGate-Escalated-From` | For `auto`: the cheaper model whose empty answer was thrown away (see [Routing](#routing)) |
| `X-LLMGate-Attempts` | Calls made, including retries and fallbacks |
| `X-LLMGate-Cost-USD`, `X-LLMGate-Latency-Ms` | Non-streaming responses only |
| `X-LLMGate-Cache` | `none`, `miss`, `refresh`, `hit-exact` or `hit-semantic` (see [Caching](#caching)) |
| `X-LLMGate-Cache-Similarity` | Similarity of the nearest stored prompt, on semantic hits and on misses with a candidate |
| `X-LLMGate-Cost-Saved-USD` | On cache hits: what the original model call cost |

Send `X-LLMGate-Fallback: off` to pin a request to the model you asked for, and `X-LLMGate-Cache: off | exact | refresh` to control the cache.

```bash
curl -s localhost:8080/v1/models -H "Authorization: Bearer $LLMGATE_API_KEY"
```

With the official OpenAI SDK, which is the drop-in test:

```bash
pip install openai && LLMGATE_MODEL=gpt-oss-20b python scripts/openai_sdk_smoke_test.py
```

Streaming, token by token:

```bash
curl -N localhost:8080/v1/chat/completions -H "Authorization: Bearer $LLMGATE_API_KEY" -H 'Content-Type: application/json' \
  -d '{"model":"gpt-oss-20b","stream":true,"messages":[{"role":"user","content":"Count to 10"}]}'
```

```bash
LLMGATE_MODEL=gemini-flash-lite python scripts/openai_sdk_stream_demo.py
```

The demo prints time to first token (TTFT).

To fill the dashboard, send a mix of models, streams, typos and early hang-ups:

```bash
python scripts/generate_traffic.py 60 3
```

Stop everything (models and data stay in Docker volumes):

```bash
docker compose down
```

### Faster on a Mac: run Ollama natively

Ollama inside Docker on macOS has no GPU access, so it runs on the CPU. Native Ollama uses Apple's Metal GPU and is several times faster.
Install it from ollama.com, run `ollama pull llama3.2:1b`, then:

```bash
OLLAMA_BASE_URL=http://host.docker.internal:11434 docker compose up -d --build --wait gateway
```

### Run the gateway without Docker (for development)

```bash
./mvnw spring-boot:run
```

This needs Java 17+, Ollama on `localhost:11434` and Postgres on `localhost:5432` (`docker compose up -d postgres`).

```bash
./mvnw test
```

The tests use fake providers, so they need no model or API keys. They do need Docker running, because they start a real Postgres container with Testcontainers.

## Access: keys, limits, budgets

Every request needs an API key, sent the way OpenAI SDKs send theirs (`Authorization: Bearer llmg_...`, so just set `api_key`). `/admin/*` needs the admin key. Only `/actuator/*` is open, for health checks and Prometheus: keep it off the public internet.

```bash
curl localhost:8080/admin/keys -H "Authorization: Bearer $LLMGATE_ADMIN_KEY" -H 'Content-Type: application/json' -d '{"name":"my-app","rpm":60,"tpm":20000,"monthlyBudgetUsd":5}'
```

The answer contains the key, once. Only its SHA-256 is stored.

| Endpoint | What it does |
|---|---|
| `POST /admin/keys` | Create a key. Leave a limit out for "no limit". |
| `GET /admin/keys` | All keys with this month's requests, tokens and spending |
| `PUT /admin/keys/{id}/limits` | Replace all three limits |
| `DELETE /admin/keys/{id}` | Revoke: at once on this instance, within 30 s on others |
| `GET /v1/usage` | The calling key's own limits and usage |

| Limit | How it works | When it is reached |
|---|---|---|
| `rpm`: requests per minute | Token bucket; cache hits count too | 429 `rate_limit_exceeded` with `Retry-After` |
| `tpm`: LLM tokens per minute | Token bucket. The estimate (prompt + `max_tokens`) is taken before the call and corrected to the real usage after | same |
| `monthlyBudgetUsd` | The worst-case cost is held before the call and swapped for the real cost after. Resets on the 1st, UTC | 429 `insufficient_quota`. Cache hits and free local models keep working |

Responses carry OpenAI's `x-ratelimit-limit-*` and `x-ratelimit-remaining-*` headers.

**Why reserve first?** If costs were only added afterwards, parallel requests would all see "budget left" and overspend together. Buckets and holds are changed by Lua scripts, which Redis runs atomically, so this also works across several gateway instances.

**Other cases covered:**
- Hanging up mid-stream is charged, from an estimate of the text sent so far.
- A key with a budget can't use a model that has no price.
- If a gateway crashes mid-request, its hold expires after 15 minutes. At most the last half second of recorded spending is lost.
- **Redis down:** rate limits are skipped, but budgets are checked in Postgres. If that is down too, keys with a budget get a 503.
- **Postgres down:** keys used recently keep working from memory.

**Limits of this design:**
- A budget can be exceeded slightly when an answer is longer than reserved. That happens if the client sends no `max_tokens` (1,000 is assumed) or the prompt has many more tokens than characters / 4, as in non-English text.
- Near the end of a budget, a request may be refused although its real cost would have fitted.
- Cached answers are shared between keys. That suits several apps of one organisation; separate customers would need separate caches.

### Checked live

`python3 scripts/limits_demo.py` creates temporary keys and tests them under load:

| Check | Result |
|---|---|
| 300 parallel requests, `rpm` 50 | exactly 50 answered, 250 refused, in 0.4 s |
| Cost of the request limit, 200 cache hits each way | p50 2.2 ms without limits, 2.5 ms with |
| 12 parallel paid requests, budget $0.0005 | 6 answered, 6 refused; $0.00030 spent |

The 6 refused requests would in fact have fitted: 200 answer tokens were reserved for each, and most used fewer. The latency row covers cache hits only. A model call adds one more Redis script, which wasn't timed.

The Grafana **Access** row shows refusals by reason and each key's spending against its budget. Metrics: `llmgate_rejected_total{reason}`, `llmgate_limiter_errors_total`. Refused requests have outcome `rejected` in `request_log`, so they don't count as errors.

## Models

Clients choose a model with the normal `model` field. The catalog lives in `application.yml` (`llmgate.models`).

| `model` | Provider | Upstream model | USD per 1M tokens (in / out) |
|---|---|---|---|
| `auto` | the gateway chooses | see [Routing](#routing) | that of the models used |
| `llama3.2:1b` (default) | ollama | llama3.2:1b | 0 / 0 |
| `gpt-oss-20b` | groq | openai/gpt-oss-20b | 0.075 / 0.30 |
| `gpt-oss-120b` | groq | openai/gpt-oss-120b | 0.15 / 0.60 |
| `gemini-flash-lite` | gemini | gemini-flash-lite-latest | 0.10 / 0.40 |
| `gemini-flash` | gemini | gemini-flash-latest | 0.30 / 2.50 |

Each catalog model has a **fallback chain** (see [Reliability](#reliability)):

| Model | Falls back to |
|---|---|
| `gpt-oss-20b` | `gemini-flash-lite` → `llama3.2:1b` |
| `gpt-oss-120b` | `gemini-flash` → `gpt-oss-20b` |
| `gemini-flash-lite` | `gpt-oss-20b` → `llama3.2:1b` |
| `gemini-flash` | `gpt-oss-120b` → `gemini-flash-lite` |
| `llama3.2:1b` | none (local, the last resort) |

- You can also send the provider's own id (`openai/gpt-oss-20b`) or `<provider>/<model>` for anything not in the catalog (`ollama/llama3.2:3b`). Pass-through models have no price, so no cost header is sent.
- Prices are paid list prices, so the gateway reports what traffic *would* cost even on free tiers. This is the baseline for measuring cache savings in Phase 5. Check the providers' pricing pages and update the numbers now and then.
- **Reasoning models** (gpt-oss, Gemini) spend part of `max_tokens` on hidden thinking, and those tokens are billed. With a small `max_tokens` the answer can be empty, with `finish_reason: "length"`.

## API

| Endpoint | Notes |
|---|---|
| `POST /v1/chat/completions` | OpenAI format. Supports `model`, `messages`, `temperature`, `top_p`, `max_tokens`, `stream`, `stream_options.include_usage`. Other fields are ignored. |
| `GET /v1/models` | Catalog models whose provider has an API key |
| `GET /actuator/health`, `/actuator/prometheus` | Health and metrics |

The response body is exactly OpenAI's. Gateway facts go in headers instead, so no client parser breaks.

Errors use OpenAI's `{"error": {"message", "type", "code"}}` shape, so client SDKs raise their normal exceptions:

| Situation | Gateway returns |
|---|---|
| Unknown model | 404 `model_not_found` |
| Bad request (the provider said 400) | 400 `invalid_request_error` |
| Provider rate-limited us | 429 `rate_limit_error` |
| Provider has no API key | 503 `provider_unavailable` |
| Provider down, or rejected the gateway's key | 502 `provider_error` |
| Provider too slow | 504 |

## Streaming

With `"stream": true`, the answer comes back as Server-Sent Events in OpenAI's format, whatever the provider:

```
data: {"object":"chat.completion.chunk","choices":[{"delta":{"role":"assistant","content":""},"finish_reason":null}],...}
data: {"object":"chat.completion.chunk","choices":[{"delta":{"content":"Hello"},"finish_reason":null}],...}
data: {"object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"stop"}],...}
data: {"object":"chat.completion.chunk","choices":[],"usage":{...}}      ← only with stream_options.include_usage
: llmgate provider=groq model=gpt-oss-20b ttft_ms=738 latency_ms=752 cost_usd=0.00002258
data: [DONE]
```

| Provider | What it sends | What the adapter does |
|---|---|---|
| Groq | OpenAI SSE, plus `delta.reasoning` chunks | Parses chunks and stops at `[DONE]`. Reasoning chunks are dropped. |
| Ollama | Newline-delimited JSON; the last line has `done: true` and token counts | Converts each line into chunks, then adds the finish and usage chunks |
| Gemini | `streamGenerateContent?alt=sse`; each event carries a running usage total | Drops thought parts and uses the last usage total |

- **Cost and TTFT are only known at the end**, after the headers have been sent. They go in an SSE comment line (`: llmgate ...`), which OpenAI clients ignore by the SSE rules. The gateway always asks the provider for usage, even when the client didn't, so it can price every request.
- **Errors before the first token** (unknown model, provider 429 or outage) are normal HTTP errors with JSON bodies. To make this possible, `ProviderAdapter.stream()` returns `Mono<Flux<Chunk>>`: the Mono succeeds only after the provider answers 2xx. Phase 4 will use that moment to fail over silently to another provider.
- **Errors after the first token** can't change the HTTP status, because 200 was already sent. The client gets an `data: {"error": {...}}` event and no `[DONE]`. OpenAI SDKs raise this as `APIError`.
- **Client disconnects cancel the upstream call.** When the user closes the tab, the Reactor subscription is cancelled, the connection to the provider closes, and generation (and billing) stops. A test checks this.
- Response headers `Cache-Control: no-cache` and `X-Accel-Buffering: no` stop proxies from buffering the stream.

Measured locally (Dec 2026; Ollama on CPU in Docker):

| Model | Time to first token | Total |
|---|---|---|
| gpt-oss-20b (Groq) | 0.74 s | 0.79 s |
| gemini-flash-lite | 0.98 s | 1.23 s |
| llama3.2:1b (Ollama) | 6.9 s | 11.6 s |

## Observability

Every request that reaches the chat pipeline is recorded **exactly once**, however it ends: success, HTTP error, error mid-stream, or the client hanging up. It goes to three places:

| Where | What it's for |
|---|---|
| **`request_log` table** (Postgres) | One row per request: model, provider, outcome, status, tokens, `cost_usd`, `latency_ms`, `ttft_ms`, error code and message, `cache`. Use it for cost reports, debugging one request, and (Phase 5) cache savings. Every response carries `X-LLMGate-Request-Id`, which is the row's `id`. |
| **Prometheus metrics** at `/actuator/prometheus` | Aggregates for dashboards and alerts: `llmgate_requests_total`, `llmgate_request_latency_seconds` (histogram), `llmgate_ttft_seconds`, `llmgate_tokens_total`, `llmgate_cost_usd_total`, plus `llmgate_request_log_*` for the writer's own health. |
| **One log line** | `request id=… model=… provider=… outcome=… status=… latency_ms=… cost_usd=…` |

The Grafana dashboard shows:
- **Stat panels:** requests, error rate, cost, p95 latency, p95 TTFT, tokens.
- **Charts:** traffic by provider, a donut of traffic per model, and outcome bars.
- **By model:** latency and TTFT (p50/p95), cost per hour, and tokens per second.
- **Errors:** errors by provider and status.
- **Writer health:** request-log queue size, rows written and rows dropped.
- **Two tables read straight from `request_log`:** cost by model, and the latest requests.

### Design choices

- **Writing logs never slows or fails a request.** Rows go into a bounded in-memory queue, which takes no time and never blocks. A background loop writes them to Postgres every 500 ms as multi-row batches, so 1,000 req/s becomes about 2 inserts/s.
  - If Postgres is down, the queue fills, and new rows are dropped and counted in `llmgate_request_log_dropped_total` rather than causing user-facing errors.
  - On a clean shutdown, the remaining rows are flushed. On a hard kill, rows still in the queue are lost.
- **Recorded exactly once.** `RequestTrace` collects facts while the request runs. An atomic flag means a client cancel racing with completion can't produce two rows.
- **Outcomes:**
  - `success`
  - `error`: an HTTP error, so nothing was streamed.
  - `stream_error`: failed after a 200, so the status column shows 200.
  - `client_disconnect`: stored as status 499, nginx's code for "client closed request".
- **Bounded metric labels.** The `model` label is the catalog id. Any `<provider>/<model>` pass-through becomes `passthrough`. Clients choose the model string, so using it raw would let anyone create unlimited Prometheus time series.
- **Counter-initialization fix.** A labelled counter series appears at its first increment, at value 1, so `increase()` never sees its 0 and undercounts. With many low-traffic label combinations, the dashboard showed 35 requests when 60 had been sent. Prometheus runs with `created-timestamp-zero-ingestion` and scrapes the protobuf format, which carries each series' creation time, so it adds the missing 0. After the fix: 30 sent, about 31.7 shown. The small excess is `increase()` extrapolating to the edges of the window.
- **Schema migrations** use Flyway over JDBC at startup. Everything at runtime uses R2DBC (reactive), so no request thread ever blocks on the database.
- **Tests run against real Postgres** (Testcontainers, the same pgvector image), not an in-memory fake.

Useful queries:

```sql
-- Spend and failures per model today
SELECT model_id, count(*), count(*) FILTER (WHERE outcome <> 'success') AS failed,
       round(sum(cost_usd), 4) AS usd, percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95_ms
FROM request_log WHERE created_at > current_date GROUP BY 1 ORDER BY usd DESC NULLS LAST;

-- What went wrong recently
SELECT created_at, model_id, provider, http_status, error_code, left(error_message, 120)
FROM request_log WHERE outcome <> 'success' ORDER BY created_at DESC LIMIT 20;
```

What the first real traffic showed (Dec 2026, free tiers):
- Groq and Gemini both rate-limited bursts with 429s.
- `gemini-flash` was overloaded: about 50 s to the first token, plus a 503 and a 60 s timeout.
- One Gemini stream failed partway with "model is experiencing high demand".

Phase 4 (retries, circuit breaker, fallback) is the response to exactly this.

## Reliability

LLM providers fail often, and in several different ways. In this project's own traffic:
- both free tiers rate-limited bursts (429);
- `gemini-flash` returned "high demand" 503s and hung past 60 s;
- one Gemini stream broke off halfway.

The gateway handles each kind of failure differently:

| Failure | Same model: retry? | Next model in the chain? | Counts against the circuit? |
|---|---|---|---|
| 5xx, timeout, lost connection, stream broke before any text | once, after a jittered backoff | yes, if the retry also fails | yes |
| 429 rate limit | **no**: retrying makes it worse | yes, at once | yes |
| 401/403 (the gateway's own key is bad) | no | yes | yes |
| Circuit open | no (skipped in 0 ms) | yes, at once | n/a |
| 400 bad request | no | **no**: every model would refuse it | no (ignored) |
| Stream broke **after** text was sent | no | **no**: the client already has partial text | yes |

How each part works:
- **Circuit breakers** (Resilience4j), one per *deployment* (`provider:upstream-model`). Gemini can be overloaded on `gemini-flash` while `gemini-flash-lite` is fine, so one breaker per provider would be too coarse.
  - A breaker opens when 50% of the last 20 calls failed (after at least 5 calls), or when 80% took longer than 25 s.
  - While open, calls are refused instantly for 30 s, so requests go straight to the fallback instead of waiting for a timeout. Then 2 trial calls decide whether it closes again.
- **Retries** use Reactor's `Retry.backoff`: 1 retry, a 300 ms base, ±50% jitter, and only for transient errors. Jitter stops many clients from hitting a recovering provider at the same moment.
- **Streams fail over until the first token.** `FirstToken` holds the stream back until real text arrives. Role-only chunks and hidden reasoning don't count. A provider that accepts the request and then fails before writing anything is replaced, and the client never sees it. After the first token the stream is committed to that provider.
- **Cloud timeouts are 30 s** (down from 60 s). An answer that hasn't started after 30 s is better served by the fallback.
- **When everything fails,** the client gets the last error, with a message listing every attempt, for example `All models in the fallback chain failed [gpt-oss-20b:error(provider_error,152ms), ...]`.
- **`request_log` records each attempt:** `attempts`, `fallback_from` and `attempt_detail`.

### Outage experiment

`scripts/outage_experiment.py` sends a steady 0.4 req/s to `gpt-oss-20b`, half of them streaming. New requests arrive on schedule whether or not earlier ones have finished, like real users. The run has three phases: 30 s healthy, 60 s with Groq forced to fail through the chaos switch, then 30 s recovered. It runs twice, once with fallback off and once with it on.

Results on 17 Dec 2026, with real free-tier providers (raw data in `results/outage-20261217-194522.json`):

| Fallback | Healthy | **Outage** | Recovered | **Overall success** | Served by |
|---|---|---|---|---|---|
| off | 83.3% (two real Groq 429s) | **0%** | 58.3% | **35.4%** (17/48) | gpt-oss-20b |
| on | 100% | **100%** | 100% | **100%** (48/48) | gemini-flash-lite 31, llama3.2:1b 11, gpt-oss-20b 6 |

What the numbers mean:
- **Not a clean "healthy" baseline.** During the fallback-on run, Groq's *real* free-tier limit kicked in after 5 requests, because the earlier run had used up the per-minute quota. Four real 429s opened the breaker before any fault was injected. The gateway absorbed a real rate-limit event as well as the injected outage, with no failed requests.
- **Latency got worse in exchange for availability.** p50 went from 0.55 s to 1.81 s overall, and p95 during the outage was 24 s. The fallbacks were slower right then: `gemini-flash-lite` took 6–13 s per answer, and `llama3.2:1b` queued on a CPU. Fallback trades speed for success. A faster cloud model as the second link would narrow the gap.
- **Recovery lag.** With fallback off, 5 requests still failed *after* Groq recovered, because the breaker stays open until its 30 s window ends. A shorter `open-duration` recovers sooner but sends more trial calls to a provider that may still be down.
- **Clean benchmark numbers** for the resume will come from Phase 9's load tests, run at a rate below the free-tier limits.

### Chaos switch (local experiments only)

With `LLMGATE_CHAOS_ENABLED=true` (which compose sets), faults can be injected into any provider at runtime. The failures look exactly like real ones to the retry and failover code.

```bash
curl -X PUT localhost:8080/admin/chaos/groq -H "Authorization: Bearer $LLMGATE_ADMIN_KEY" -H 'Content-Type: application/json' -d '{"errorRate":1.0,"status":503}'
```

Other faults:
- `{"status":429}` for a rate limit
- `{"latencyMs":40000}` for a hang
- `{"streamErrorRate":1,"streamErrorAfter":1}` for a stream that breaks off

```bash
curl localhost:8080/admin/circuits -H "Authorization: Bearer $LLMGATE_ADMIN_KEY"           # breaker state per deployment
```

```bash
curl -X DELETE localhost:8080/admin/chaos -H "Authorization: Bearer $LLMGATE_ADMIN_KEY"    # back to normal
```

`/admin/*` needs the admin key (see [Access](#access-keys-limits-budgets)).

The Grafana dashboard has a **Resilience** row: circuit state per deployment over time, fallbacks per second (from → to, with the reason), calls by result (success, error, circuit_open, retry), and the share of requests answered by a fallback.

## Routing

`model: "auto"` lets the gateway choose. It asks `gpt-oss-20b` first. If that answer is empty because the model spent all of `max_tokens` on hidden reasoning (`finish_reason: "length"`, no text), the gateway throws it away and asks `gpt-oss-120b`.

- **Streams escalate too.** Nothing is sent until the first real token, so the client never sees the discarded attempt.
- **Costs are honest.** Both calls are billed, so the cost header, metrics and `request_log` include the discarded one.
- **Escalation is not a fallback.** An outage or rate limit on the cheap model also moves the request up, but is reported as `X-LLMGate-Fallback-From`. Empty answers don't count against the circuit breaker.
- A partly written answer is kept, and a model you name yourself is never switched for an empty answer.
- The ladder is configuration: `llmgate.routing.auto` in `application.yml`.

### How it was chosen

`eval/` holds 76 prompts with known answers: 8 each of 8 everyday kinds (facts, extraction, editing, arithmetic, code, logic, maths, obscure facts) and 12 deliberately hard ones. Each model answered every prompt once, and the routing methods were then compared offline on those answers. Tuned methods were tuned on half the prompts (dev) and scored on the other half (test).

| Method | Dev right | Test right | Test cost vs always large |
|---|---|---|---|
| Always small (`llama3.2:1b`) | 21/38 | 15/38 | -100% |
| Always medium (`gpt-oss-20b`) | 35/38 | 35/38 | -58% |
| Always large (`gpt-oss-120b`) | 38/38 | 37/38 | 0% |
| Prompt length | 35/38 | 35/38 | -58% (it always picks medium) |
| Nearest neighbours on embeddings | 36/38 | 36/38 | -29% |
| **Medium, escalate when empty** (used) | 38/38 | 36/38 | **-45%** |
| Nearest neighbours + escalate | 38/38 | 36/38 | -29% |
| Perfect foresight | 38/38 | 37/38 | -60% |

Predicting difficulty from the prompt didn't pay off: the embedding router matched the simple ladder's test score at a higher cost. Short prompts can be hard ("How many primes...") and long ones easy.

**Over all 76 prompts:** 74 right against 75 for always large, for 31% less money.

**Limits of this result:**
- **The saving comes from easy prompts.** On the 64 everyday prompts `auto` costs 53% less with the same score (64/64). On the 12 hard ones it costs **21% more**, because it often pays for both models, and gets 10 right instead of 11.
- **It can't catch a confident wrong answer**, only an empty one. Two hard prompts failed that way.
- **The set is small.** A difference of one or two answers is noise. Also, the escalation rule was written after seeing which prompts failed, test half included, so the table flatters it. That is why there is a fresh live check below.
- Two answers of the small model were marked wrong by hand, where the grader had matched the right word by accident (`OVERRIDES` in `collect_answers.py`).

### Live check on new prompts

`eval/validate_auto.py` ran 20 prompts through the running gateway (cache off). They were written after the design was frozen: 10 easy, 10 meant to be hard.

| | Right | Total cost | p50 latency | Slowest |
|---|---|---|---|---|
| `auto` | 19/20 | $0.00347 (**-29%**) | 656 ms | 8.2 s |
| Always `gpt-oss-120b` | 19/20 | $0.00488 | 781 ms | 4.5 s |

- `gpt-oss-20b` answered 19 prompts itself. The one that escalated ran out of tokens on `gpt-oss-120b` too, so it was wrong either way, cost extra and was the slowest request.
- So this run confirms the saving, but not that escalation rescues answers: always using `gpt-oss-20b` would have scored the same here. The evidence for that is the 76-prompt set, where escalating fixed 4 of the 6 prompts it got wrong.
- One `auto` request was rate limited by Groq's free tier and answered by `gpt-oss-120b` as a fallback. It was left out and run again.

```bash
python3 eval/compare_routers.py                              # offline; needs Ollama for the embeddings
```

```bash
python3 eval/collect_answers.py --url http://localhost:8080  # asks the models; resumes where it stopped
```

The Grafana dashboard's **Routing** row shows the share of `auto` requests that escalated, which models answered, and escalations over time. Metrics: `llmgate_escalations_total{from,to}`, and the `route` label (`auto` or `direct`) on `llmgate_requests_total`. `request_log` has `escalated_from`.

## Caching

Before any model is called, the gateway checks two cache layers:

| Layer | Matches | Store | Lookup cost |
|---|---|---|---|
| **Exact** | Byte-identical requests: same model, messages, `temperature`, `top_p`, `max_tokens` (SHA-256 of them) | Redis, 24 h TTL | ~1 ms in Redis; p50 19 ms end to end |
| **Semantic** | Single-turn prompts with the same meaning ("What is Docker?" / "Explain what Docker is.") | Postgres + pgvector, 24 h TTL | ~100 ms: a local embedding (`nomic-embed-text` on Ollama, ~30 ms) plus a vector search |

A hit is sent as JSON or as a stream, whichever the client asked for. Its headers say `X-LLMGate-Provider: cache` and `X-LLMGate-Cache: hit-exact` or `hit-semantic`, with `X-LLMGate-Cache-Similarity` and `X-LLMGate-Cost-Saved-USD`.

**What gets stored.** Only complete answers (`finish_reason: stop`) from the model that was asked for (for `auto`, any model in its ladder; `auto` has its own entries). A fallback model's answer is never stored as the requested model's. Answers are stored in the background after the response has been sent.

**What never uses the cache:**
- requests with `temperature` above 1.0 (the client wants variety)
- requests sent with `X-LLMGate-Cache: off`
- multi-turn conversations, for the semantic layer only: "and in Java?" means nothing without the turns before it

The exact layer still applies to multi-turn conversations. `X-LLMGate-Cache: exact` turns off the semantic layer for one request, and `refresh` skips the lookup and replaces the stored answer.

**Known gap: identical requests that arrive together.** Until the first answer is stored, each of them calls the model. Making the others wait for the first one would fix this; it isn't built.

**The cache never breaks a request.** Every lookup has a timeout. If Redis, Postgres or the embedding model fails, the request counts as a miss (tested with a broken embedding model).

### Making the semantic cache safe

A semantic cache that serves the wrong answer is worse than no cache. A miss costs one model call; a wrong hit gives a user the answer to someone else's question. `scripts/cache_threshold_eval.py` scores 24 paraphrase pairs and 24 look-alike pairs that need different answers.

| | Paraphrases served | Wrong answers |
|---|---|---|
| Similarity ≥ 0.88 only | 21/24 | **6/24** |
| Similarity ≥ 0.88 only, with a shared "Answer in at most two sentences." | 24/24 | **15/24** |
| Similarity ≥ 0.96 only, with longer shared boilerplate | 20/24 | 0/24 |
| **Similarity ≥ 0.88 + both guards** (any of the three suffixes) | **18/24** | **0/24** |

**Similarity thresholds alone don't hold up.** Shared text in the prompt, such as an app's standard instruction, pushes every score up. The lowest safe threshold moved from 0.92 with no suffix to 0.96 with a long one. Embeddings also barely notice a swapped word: "undo the last git **commit**" and "...git **push**" score 0.93. The live benchmark served exactly that wrong answer before the second guard below existed.

So a stored answer is reused only if all three checks pass:
1. **Cosine similarity ≥ 0.88**, against the top 3 nearest stored prompts for the same model, system prompt and settings.
2. **Same numbers, names and quoted text** (`PromptGuard.key`, enforced in the SQL `WHERE` clause). This separates World War 1 from World War 2, USD from EUR, and French from Spanish.
3. **Not a word swap** (`PromptGuard.isWordSwap`). The prompts are rejected if each has one or two content words the other lacks: commit/push, reverse/sort, autumn/spring. Real paraphrases usually reword more, or only add words. Shared boilerplate cancels out of a word comparison, so unlike a threshold this check doesn't drift.

The guards cost about a quarter of the paraphrase hits (18/24 instead of 24/24). That's the intended trade.

*Caveat:* the guards were designed on these 48 pairs. The live benchmark below adds 8 held-out trap pairs the rules never saw: `string→int` / `int→string`, delete/rename a git branch, LEFT/RIGHT JOIN, and CPU-bound/IO-bound.

### Benchmark

`scripts/cache_benchmark.py` sends 150 help-desk-style questions to `gpt-oss-20b`, one every 2 s. The traffic covers 30 intents, each asked in 1–3 phrasings, with Zipf popularity so a few questions are asked often and most rarely. Seven intent pairs are look-alike traps. Every cache hit is audited: if its answer was generated for a different intent, it counts as a wrong answer.

Results on 17 Dec 2026, with real Groq and the cache cleared first (raw data in `results/`):

| Run | Hit rate (exact + semantic) | Repeat questions served from cache | Wrong answers | Cost vs no cache | p50 latency: hit / miss |
|---|---|---|---|---|---|
| 1: similarity + number/name guard only | 81% (75 + 6) | 98% | **2** (git commit → push answer, then the same again via the exact layer) | −83% | 19 ms / 605 ms |
| **2: + word-swap guard** | **78% (112 + 5)** | **94%** | **0 of 117 hits** | **−74%** | **18 ms / 729 ms** |
| 3: same, during a Groq outage (free-tier 429s) | 35% (52 + 1) | 43% | 0 of 53 hits | −53% | 19 ms / 1.6 s |

What the runs show:
- **Run 1 is why the word-swap guard exists.** The wrong answer was then copied into the exact layer, which is how one bad match became two wrong answers.
- **The hit rate depends on the traffic.** Here most requests repeat an earlier question word for word, so the exact layer does most of the work (112 of 117 hits). The semantic layer adds 5 hits, at about 4× the lookup cost of an exact hit but still about 9× faster than calling the model.
- **Run 3 hit a real outage.** Three benchmarks in a row used up Groq's free-tier limit; the circuit opened and Gemini answered 69 requests. Fallback answers are not stored as `gpt-oss-20b`'s, so those questions missed again and again. Caching wrong-model answers would hide an outage behind stale answers; not caching them costs hit rate while a provider is down. A future option is to store fallback answers under the fallback model's own key.
- After run 2, words with the same stem ("different"/"difference") stopped counting as a swap. On the eval pairs, that raised paraphrase hits from 17 to 18 of 24 with zero wrong answers. Run 3 used the final rules.

### Operating the cache

```bash
curl localhost:8080/admin/cache -H "Authorization: Bearer $LLMGATE_ADMIN_KEY"            # entries per layer
```

```bash
curl -X DELETE localhost:8080/admin/cache -H "Authorization: Bearer $LLMGATE_ADMIN_KEY"  # empty both layers (e.g. after changing a system prompt's meaning)
```

```bash
python scripts/cache_threshold_eval.py --suffix " Answer in two sentences."   # re-tune with your app's prompts
```

The Grafana dashboard's **Cache** row shows:
- hit rate and money saved
- the cost reduction in percent
- hit versus miss latency
- requests by cache result
- lookup time per layer
- the distribution of nearest-match similarity (useful when tuning the threshold)
- the most reused semantic entries

Metrics: `llmgate_cache_lookups_total{layer,result}`, `llmgate_cache_rejected_total{reason}`, `llmgate_cache_similarity_percent`, `llmgate_cache_saved_usd_total`. `request_log` has `cache`, `cache_similarity` and `cost_saved_usd`.

Changing the embedding model needs a migration (the column is `vector(768)`). Entries record which embedding model produced them, so lookups never compare vectors from different models.

## Load tests

`python3 bench/run.py` starts a separate throwaway stack with a mock provider that takes exactly 100 ms, so the numbers show the gateway and not a model. The gateway gets 2 CPU cores and 1 GB of memory. Requests arrive at a fixed rate whether or not earlier ones have finished. API key check, rate limits, budget and request log are all on.

| Load, 20 s each | p50 | p95 | p99 | Failed |
|---|---|---|---|---|
| The mock alone, 2,000 req/s | 100.6 ms | 101.2 ms | 102.5 ms | 0 |
| Through the gateway, 1,000 req/s | 101.3 ms | 116 ms | 171 ms | 0 |
| Through the gateway, 2,000 req/s | 101.1 ms | 105 ms | 125 ms | 0 |
| Through the gateway, 3,000 req/s | 101.3 ms | 110 ms | 139 ms | 0 |
| 1,000 streams/s, first token | 101.6 ms | | 226 ms | 0 |
| Exact cache hits, 4,000 req/s | 0.4 ms | 1.8 ms | 10.5 ms | 0 |

So the gateway adds about **1 ms at the median**, and 4 to 15 ms at p95.

### What the first run found

The first version collapsed at 2,000 req/s: p95 of 9.3 s, 14% of requests failed, and more could not even be sent. Streams then failed too, after the load had dropped. The causes:

| Problem | Fix |
|---|---|
| No limit on requests in progress. They piled up, and the gateway's own overload looked like provider failures, so the circuit breaker cut off a healthy provider. | `OverloadFilter`: above 1,000 in progress, an immediate 503 with `Retry-After` |
| The budget check read every in-flight request's hold, so it got slower as traffic grew | A running total: the average Redis script went from 121 to 17 µs |
| One Postgres write per request, all to the same row | `UsageLedger` adds up and writes twice a second. After 203,825 model calls, its total matched `request_log` exactly. |
| Below 2 GB of memory, Java picks its serial garbage collector | G1, asked for explicitly |
| Streams stopped reading at `[DONE]`, just before the response ended. That closed the connection, so each stream needed a new one until no ports were left. | Read to the end. Real streams also save a TLS handshake. |

**Limits of these numbers:**
- Gateway, databases, mock and load generator all shared one laptop (Apple M2), so timings vary. One 500 req/s step showed a p95 of 240 ms; three repeats gave 102 to 103 ms.
- Steps of 20 seconds don't show slow leaks.
- The semantic cache was off, because its cost is the embedding model's (see [Caching](#caching)).
- With a slower provider more requests are in progress at once: at 1 s per answer, the limit of 1,000 is reached at about 1,000 req/s.

All runs are in `results/load-*.json`.

## Deploying

[deploy/README.md](deploy/README.md) describes the AWS setup: one server, automatic HTTPS, only `/v1` and the health check public. `.github/workflows/ci.yml` runs the tests on every push to `main` and on pull requests.

## Code layout

```
src/main/java/dev/llmgate/
├── api/                 ChatController (/v1/*), ChatService (the pipeline), ApiExceptionHandler, dto/
├── routing/             ModelRegistry: "model" → RoutePlan (the "auto" ladder, fallbacks, prices)
├── access/              AccessFilter (who), UsageLimiter (how much: Redis scripts), ApiKeyStore, KeyController
├── cost/                CostCalculator
├── observability/       RequestTrace → RequestRecord → RequestObserver (GatewayMetrics + RequestLogWriter)
├── resilience/          FailoverExecutor (retry + breaker + fallback), CircuitBreakers, FirstToken, Attempt, OverloadFilter
├── chaos/               ChaosAdapter (fault-injecting wrapper), ChaosState, Fault
├── cache/               ResponseCache (exact → semantic → store), ExactCache (Redis), SemanticCache (pgvector),
│                        PromptGuard (number/name + word-swap checks), OllamaEmbedder, CacheKeys
├── admin/               /admin/circuits, /admin/chaos, /admin/cache
├── provider/            ProviderAdapter interface, ProviderException, ProviderErrors (status mapping)
│   ├── ollama/          OpenAI ⇄ Ollama /api/chat
│   ├── openai/          OpenAI-compatible providers (Groq): no translation needed
│   ├── gemini/          OpenAI ⇄ Gemini generateContent / streamGenerateContent
│   └── ChunkFactory, SseJson   shared streaming helpers
└── config/              GatewayProperties (llmgate.* in application.yml), ProvidersConfig (adapter beans)
```

### How a request flows today (Phase 7)

```
client ─▶ AccessFilter (API key?) ─▶ ChatController ─▶ ChatService
                                       ─▶ UsageLimiter.admit: requests per minute
                                       ─▶ ModelRegistry.plan(model) = [model or "auto" ladder, then fallbacks]
                                       ─▶ ResponseCache: Redis exact key? ─▶ hit: answer now (provider "cache")
                                                         embed prompt ─▶ pgvector top 3 + guards? ─▶ hit: answer now
                                       ─▶ (miss) UsageLimiter.reserve: tokens per minute, budget
                                       ─▶ FailoverExecutor: for each model: circuit open? skip
                                              └─ adapter.complete / adapter.stream (+ FirstToken) ─▶ Ollama / Groq / Gemini
                                                 transient error → retry once │ 429 / still failing → next model
                                                 "auto" and an empty answer → next model in the ladder
       ◀─ OpenAI JSON + X-LLMGate-* headers, or SSE chunks + stats comment + [DONE]
                     │ complete answer from the model asked for ─▶ stored in Redis + pgvector (background)
                     │ when the request ends, however it ends (once)
                     ▼
              RequestObserver ─▶ Prometheus metrics (in memory, scraped every 5 s) ─▶ Grafana
                              ─▶ bounded queue ─▶ batch insert every 500 ms ─▶ Postgres request_log ─▶ Grafana tables
```

Later phases plug into `ChatService`: PII redaction.

## Design notes

- **WebFlux instead of MVC.** LLM calls spend seconds waiting on the network. Netty's event loop handles many in-flight requests on a few threads, and streaming (Phase 2) maps directly onto `Flux`.
- **Native Ollama API instead of its `/v1` OpenAI shim.** This is deliberate. The adapter has to translate between formats (for example `max_tokens` → `options.num_predict`, and token counts to `usage`), which is the same work the Gemini adapter will need.
- **Unknown request fields are ignored**, so any OpenAI client works even when it sends fields the gateway doesn't use yet.
- **Gemini translation.** System messages move into `systemInstruction`, `assistant` becomes `model`, and consecutive same-role turns are merged (Gemini rejects them). Thought parts are dropped from the answer, but their tokens count toward `completion_tokens`, because they are billed. Finish reasons are mapped to OpenAI's words: `MAX_TOKENS` becomes `length`, and `SAFETY` becomes `content_filter`.
- **API keys go in headers, never URLs** (Gemini also accepts `?key=`), so they can't leak into logs or error messages. A test checks that error messages don't contain the key.
- **401 from a provider becomes 502, not 401.** The gateway's key is wrong, not the client's.
