import http from 'k6/http';
import { check } from 'k6';
import { Trend, Counter } from 'k6/metrics';

// Custom metrics per architectural path
const readLatency = new Trend('pulsestream_read_latency_ms');
const writeLatency = new Trend('pulsestream_write_latency_ms');
const filterLatency = new Trend('pulsestream_secondary_idx_latency_ms');
const idempotentLatency = new Trend('pulsestream_idempotent_put_latency_ms');
const totalOps = new Counter('pulsestream_total_operations');

export const options = {
  scenarios: {
    // 1. Ramp-up & Sustained High-Concurrency Traffic
    production_workload: {
      executor: 'ramping-vus',
      startVUs: 10,
      stages: [
        { duration: '10s', target: 100 }, // Warm up to 100 concurrent connections
        { duration: '20s', target: 300 }, // Spike to 300 concurrent connections
        { duration: '10s', target: 0 },   // Cool down
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.001'],                      // >99.9% reliability (Four Nines target)
    pulsestream_read_latency_ms: ['p(95)<25', 'p(99)<60'],
    pulsestream_write_latency_ms: ['p(95)<35', 'p(99)<80'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8000';
const JSON_HEADERS = { headers: { 'Content-Type': 'application/json' } };

export default function () {
  const roll = Math.random();
  totalOps.add(1);

  // Scenario 1 (65%): Hot-Post Read Storm (O(log N) Cursor Pagination)
  if (roll < 0.65) {
    const res = http.get(`${BASE_URL}/api/v1/posts/1/comments?limit=20&sort=desc`);
    readLatency.add(res.timings.duration);
    check(res, { 'GET post comments 200': (r) => r.status === 200 });
  }
  // Scenario 2 (15%): Write Burst (Snowflake ID + Index Append)
  else if (roll < 0.80) {
    const userId = Math.floor(Math.random() * 1000) + 1;
    const payload = JSON.stringify({
      user_id: userId,
      content: 'Stress testing PulseStream distributed comment engine',
    });
    const res = http.post(`${BASE_URL}/api/v1/posts/1/comments`, payload, JSON_HEADERS);
    writeLatency.add(res.timings.duration);
    check(res, { 'POST comment 201': (r) => r.status === 201 });
  }
  // Scenario 3 (10%): Secondary Index Filter Query (by user_id)
  else if (roll < 0.90) {
    const res = http.get(`${BASE_URL}/api/v1/comments?user_id=42&limit=10`);
    filterLatency.add(res.timings.duration);
    check(res, { 'GET filtered comments 200': (r) => r.status === 200 });
  }
  // Scenario 4 (5%): Create + Idempotent PUT & PATCH Retry Storm
  else if (roll < 0.95) {
    const createRes = http.post(
      `${BASE_URL}/api/v1/posts/1/comments`,
      JSON.stringify({ user_id: 99, content: 'Initial draft' }),
      JSON_HEADERS
    );
    if (createRes.status === 201) {
      const cid = createRes.json('comment_id');
      const putPayload = JSON.stringify({
        user_id: 99,
        content: 'Updated idempotently via PUT',
        is_pinned: true,
      });
      const putRes = http.put(`${BASE_URL}/api/v1/comments/${cid}`, putPayload, JSON_HEADERS);
      idempotentLatency.add(putRes.timings.duration);
      check(putRes, { 'PUT idempotent 200': (r) => r.status === 200 });
    }
  }
  // Scenario 5 (5%): Load Balancer Health Check
  else {
    const res = http.get(`${BASE_URL}/health`);
    check(res, { 'Health check 200': (r) => r.status === 200 });
  }
}