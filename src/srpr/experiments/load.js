// Load generator of the experiments (k6 2.4.0), started by srpr.experiments in a container.
// Scenarios come as a JSON list in SCENARIOS:
//   steady: {name, strategy, rate, vus, duration, start?, clients | client}  constant arrival rate
//   burst:  {name, strategy, burst, client}  `burst` requests at one moment, one per VU
// `client` = one (hot) client shared by all requests, `clients` = that many clients in turn.
// With LOG=1 every request is one CSV line on the console (client/requests.csv):
//   start_ms,status,duration_ms,error_code,client_id,client_request_id,strategy,scenario
import http from 'k6/http';
import exec from 'k6/execution';
import { sleep } from 'k6';

const TARGETS = __ENV.TARGETS.split(',');
const RUN = __ENV.RUN_ID;
const WARM_MS = Number(__ENV.WARM || 0) * 1000;
const LOG = __ENV.LOG === '1';
const SCENARIOS = JSON.parse(__ENV.SCENARIOS);

// 429 (over the limit) and 503 (fail-closed) are answers of the limiter, not failed requests.
http.setResponseCallback(http.expectedStatuses(200, 429, 503));

const scenarios = {};
for (const s of SCENARIOS) {
  const env = { NAME: s.name, STRATEGY: s.strategy, CLIENTS: String(s.clients || 0), CLIENT: s.client || '' };
  scenarios[s.name] = s.burst
    ? { executor: 'per-vu-iterations', vus: s.burst, iterations: 1, maxDuration: '60s', exec: 'burst', env }
    : {
        executor: 'constant-arrival-rate', rate: s.rate, timeUnit: '1s', duration: s.duration + 's',
        startTime: (s.start || 0) + 's', preAllocatedVUs: s.vus, maxVUs: s.vus, gracefulStop: '5s',
        exec: 'steady', env,
      };
}

export const options = {
  scenarios,
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(99)', 'max', 'count'],
  // Thresholds that always pass: they only put the metrics of the measured phase into the summary.
  thresholds: { 'http_req_duration{phase:main}': ['max>=0'], 'http_reqs{phase:main}': ['count>=0'] },
};

export function setup() {
  // t0: start of the load (the first WARM seconds are not measured); go: moment of the bursts.
  return { t0: Date.now(), go: Date.now() + 5000 };
}

function clientId() {
  if (__ENV.CLIENT) return RUN + '-' + __ENV.CLIENT;
  return RUN + '-c' + (exec.scenario.iterationInTest % Number(__ENV.CLIENTS));
}

function request(target, data) {
  const start = Date.now();
  const cid = clientId();
  const rid = RUN + '-' + __ENV.NAME + '-' + exec.scenario.iterationInTest;
  const phase = start - data.t0 < WARM_MS ? 'warm' : 'main';
  const res = http.get('http://' + target + '/limited/' + __ENV.STRATEGY, {
    headers: { 'X-Client-Id': cid, 'X-Request-Id': rid }, timeout: '5s', tags: { phase },
  });
  if (LOG) {
    console.log([start, res.status, res.timings.duration.toFixed(3), res.error_code, cid, rid,
      __ENV.STRATEGY, __ENV.NAME].join(','));
  }
}

export function steady(data) {
  // Requests go to the instances in turn, so every client reaches all of them.
  request(TARGETS[exec.scenario.iterationInTest % TARGETS.length], data);
}

export function burst(data) {
  // Each VU uses one instance: /healthz opens the connection, the request starts at `go`.
  const target = TARGETS[exec.vu.idInTest % TARGETS.length];
  http.get('http://' + target + '/healthz', { tags: { phase: 'warm' } });
  sleep(Math.max(0, data.go - Date.now()) / 1000);
  request(target, data);
}

export function handleSummary(data) {
  return { '/out/summary.json': JSON.stringify(data) };
}
