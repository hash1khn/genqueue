// Steady state: a constant arrival rate below capacity. Throughput should
// match the arrival rate, nothing should be rejected, and queue wait should
// stay near zero.
import { submit, uniqueKey, summary, PRO } from './lib.js';

const RATE = Number(__ENV.RATE || 25);

export const options = {
  scenarios: {
    steady: {
      executor: 'constant-arrival-rate', // a fixed number of jobs per second, however slow the answers
      rate: RATE, timeUnit: '1s', duration: __ENV.DURATION || '60s',
      preAllocatedVUs: 20, maxVUs: 100,
    },
  },
};

export default function () {
  submit(uniqueKey(), PRO);
}

export const handleSummary = summary(__ENV.NAME || 'steady');
