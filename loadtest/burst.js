// Backpressure: arrivals far above capacity for 30s. The lane fills to its
// backlog limit, then new jobs get 429 queue_full with a Retry-After instead
// of joining an ever longer queue. Accepted jobs' latency must stay bounded
// (backlog / throughput), and every accepted job must still finish.
import { submit, uniqueKey, summary, PRO } from './lib.js';

export const options = {
  scenarios: {
    burst: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 150), timeUnit: '1s', duration: '30s',
      preAllocatedVUs: 50, maxVUs: 300,
    },
  },
};

export default function () {
  submit(uniqueKey(), PRO);
}

export const handleSummary = summary('burst');
