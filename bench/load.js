// One load step. Requests start at a fixed rate whether or not earlier ones have finished, so a slow gateway
// can't hide its slowness by receiving less traffic ("coordinated omission").
import http from 'k6/http';
import { check } from 'k6';

const { SCENARIO, RATE, SECONDS } = __ENV;
const json = { 'Content-Type': 'application/json' };
const target = SCENARIO === 'direct' ? 'http://mock:9000/chat/completions' : 'http://gateway:8080/v1/chat/completions';

export const options = {
  discardResponseBodies: false,
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    load: { executor: 'constant-arrival-rate', rate: +RATE, timeUnit: '1s', duration: `${SECONDS}s`, preAllocatedVUs: Math.min(4000, Math.ceil(RATE * 0.5) + 20), maxVUs: 4000 },
  },
};

export function setup() {
  if (SCENARIO === 'direct') return { headers: json };
  const made = http.post('http://gateway:8080/admin/keys',
    // every limit on, none ever reached
    JSON.stringify({ name: 'bench', rpm: 100000000, tpm: 2000000000, monthlyBudgetUsd: 100000 }),
    { headers: { ...json, Authorization: 'Bearer bench-only-admin-key-000000' } });
  const headers = { ...json, Authorization: `Bearer ${made.json('key')}` };
  if (SCENARIO !== 'cached') headers['X-LLMGate-Cache'] = 'off';
  http.post(target, body(), { headers });
  return { headers };
}

const body = () => JSON.stringify({ model: 'gpt-oss-20b', max_tokens: 100, stream: SCENARIO === 'stream',
  messages: [{ role: 'user', content: 'Explain what a load balancer does, in two sentences.' }] });

export default function (data) {
  const r = http.post(target, body(), { headers: data.headers, timeout: '30s' });
  check(r, { ok: (x) => x.status === 200 && (SCENARIO !== 'stream' || x.body.includes('[DONE]'))
    && (SCENARIO !== 'cached' || x.headers['X-Llmgate-Cache'] === 'hit-exact') });
}

export function handleSummary(data) {
  const m = data.metrics, d = m.http_req_duration.values, w = m.http_req_waiting.values;
  return { stdout: 'RESULT ' + JSON.stringify({ sent: m.iterations.values.count, ok: m.checks ? m.checks.values.passes : 0,
    dropped: m.dropped_iterations ? m.dropped_iterations.values.count : 0,
    p50: d.med, p95: d['p(95)'], p99: d['p(99)'], max: d.max, ttfb_p50: w.med, ttfb_p95: w['p(95)'], ttfb_p99: w['p(99)'] }) + '\n' };
}
