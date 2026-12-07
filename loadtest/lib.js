// Shared by every load test. `make bench` (cmd/bench) runs these in Docker
// and passes BASE_URL and RUN_ID; every job a run creates has an
// Idempotency-Key starting with RUN_ID, which is how the report finds them in
// Postgres afterwards.
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

export const BASE = __ENV.BASE_URL || 'http://localhost:8080';
export const RUN = __ENV.RUN_ID || `manual${Date.now()}`;

// Bench tenants (created by make bench) with limits high enough that only
// the queue-depth limit (queue_full) ever turns work away.
export const PRO = 'gq_bench_pro';
export const FREE = 'gq_bench_free';

// One counter per answer, so the summary can say exactly what happened.
const counters = {
  202: new Counter('accepted'),
  200: new Counter('replayed'),
  409: new Counter('conflict'),
  rate_limited: new Counter('rejected_rate_limited'),
  tenant_concurrency: new Counter('rejected_tenant_concurrency'),
  queue_full: new Counter('rejected_queue_full'),
  other: new Counter('unexpected'),
};

// A key no other request in this run uses.
export function uniqueKey() {
  return `${RUN}-${exec.scenario.name}-${exec.scenario.iterationInTest}`;
}

// submit sends one POST /v1/generations and counts its answer.
export function submit(key, apiKey, { model = 'mock-image-fast', prompt = `bench ${key}` } = {}) {
  const res = http.post(`${BASE}/v1/generations`, JSON.stringify({ model, prompt }), {
    headers: { Authorization: `Bearer ${apiKey}`, 'Idempotency-Key': key, 'Content-Type': 'application/json' },
    tags: { name: 'POST /v1/generations' },
    // 409 and 429 are answers the tests expect, not failed requests.
    responseCallback: http.expectedStatuses(200, 202, 409, 429),
  });
  let counter = counters[res.status];
  if (res.status === 429) {
    counter = counters[res.json('error.code')];
  }
  (counter || counters.other).add(1);
  return res;
}

// summary writes the k6 summary where cmd/bench reads it, and nothing to stdout.
export function summary(name) {
  return (data) => ({ [`/results/${name}.k6.json`]: JSON.stringify(data) });
}
