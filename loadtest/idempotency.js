// Duplicate submissions: 50 VUs hammer the same 200 Idempotency-Keys
// concurrently for 20s. Exactly 200 jobs may exist afterwards and exactly 200
// requests may get 202; every other request with the same body gets 200 (a
// replay of the original job), and one with a different body gets 409.
import { submit, summary, PRO, RUN } from './lib.js';

export const KEYS = 200;

export const options = {
  scenarios: {
    duplicates: { executor: 'constant-vus', vus: 50, duration: '20s' },
  },
};

export default function () {
  const n = Math.floor(Math.random() * KEYS);
  // 1 request in 20 reuses the key with a different body: must be 409, never a second job.
  const prompt = Math.random() < 0.05 ? `different body ${Math.random()}` : `same body ${n}`;
  submit(`${RUN}-k${n}`, PRO, { prompt });
}

export const handleSummary = summary('idempotency');
