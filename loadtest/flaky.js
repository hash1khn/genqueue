// A flaky provider: cmd/bench runs the worker with MOCK_FAILURE_SCALE raised
// so about 20% of attempts fail transiently. Retries (full-jitter backoff
// through the outbox) should still get nearly every job to succeeded, and
// the report shows the GPU time the failed attempts wasted.
import { submit, uniqueKey, summary, PRO } from './lib.js';

export const options = {
  scenarios: {
    flaky: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 20), timeUnit: '1s', duration: '60s',
      preAllocatedVUs: 20, maxVUs: 100,
    },
  },
};

export default function () {
  submit(uniqueKey(), PRO);
}

export const handleSummary = summary('flaky');
