// Priority lanes: free traffic floods the low lane beyond capacity while pro
// traffic arrives at a modest rate on the high lane. Pro queue wait should
// stay low (workers prefer the high lane 4 fetches in 5), and free jobs should
// still complete (the 1 in 5, plus whatever capacity pro leaves).
import { submit, uniqueKey, summary, PRO, FREE } from './lib.js';

export const options = {
  scenarios: {
    free: {
      executor: 'constant-arrival-rate', exec: 'free',
      rate: Number(__ENV.FREE_RATE || 60), timeUnit: '1s', duration: '60s',
      preAllocatedVUs: 30, maxVUs: 200,
    },
    pro: {
      executor: 'constant-arrival-rate', exec: 'pro',
      rate: Number(__ENV.PRO_RATE || 10), timeUnit: '1s', duration: '60s',
      preAllocatedVUs: 10, maxVUs: 50,
    },
  },
};

export function free() {
  submit(uniqueKey(), FREE);
}

export function pro() {
  submit(uniqueKey(), PRO);
}

export const handleSummary = summary('priority');
