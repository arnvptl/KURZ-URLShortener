// loadtest/stress.js -- stepped stress benchmark for the URL shortener redirect path.
//
// GATE / TARGETS
//   Step 1: 5,000 rps for 30s   (scenario redirect_5k)
//   Step 2: 7,500 rps for 30s   (scenario redirect_7_5k, starts at t=30s)
//   Step 3: 10,000 rps for 30s  (scenario redirect_10k, starts at t=60s)
//   All steps use GET /{code} (80/20 hot-key mix) through NGINX.
//   Pass requires: dropped_iterations == 0 across all three steps,
//   http_req_failed < 2% (aggregate and per step), checks rate > 98%,
//   redirect p95 < 300 ms and p99 < 800 ms (aggregate and per step).
//   The 2% error budget is deliberately looser than smoke/stable because the
//   10k step is exploratory; dropped_iterations stays a hard count==0 gate.
//   Thresholds are tripwires for the local Docker stack, not SLO guarantees.
//
// RUN
//   k6 run loadtest/stress.js
//   make benchmark-stress
//
// ENV OVERRIDE
//   BASE_URL=http://localhost:8080 k6 run loadtest/stress.js
//
// WHY THREE constant-arrival-rate SCENARIOS INSTEAD OF ramping-vus
//   The ramp is deliberately open-model steps: three independent
//   constant-arrival-rate scenarios with startTime 0s / 30s / 60s. Each one
//   demands its rate regardless of server latency. A ramping-vus executor is
//   closed-model: when the server slows down its VUs spend longer per iteration
//   and the generator sends fewer requests, which masks the slowdown. With
//   arrival-rate steps, a slow server shows up as rising latency, and if k6
//   cannot keep up it shows up as dropped_iterations, never as quietly lower
//   load. Steps are contiguous; a previous step only overlaps the next if it is
//   still inside its 20s gracefulStop window (which would itself mean drops or
//   very slow iterations).
//
// WHY dropped_iterations == 0 IS A HARD GATE
//   k6 drops a scheduled iteration whenever no VU is free and maxVUs has
//   already been reached, and the run still exits 0 unless a threshold fails.
//   dropped_iterations == 0 proves every scheduled request in every step was
//   actually issued, i.e. the generator kept up with 5k/7.5k/10k rps and the
//   reported latency and error rates describe the offered load.
//
// VU SIZING (Little's Law: VUs >= rate x mean iteration latency)
//   preAllocatedVUs is roughly 2x what each rate needs at ~40 ms per request
//   (5k: 400, 7.5k: 600, 10k: 800); maxVUs (2000/3000/4000) absorbs growth up
//   to ~400-500 ms mean latency before k6 would start dropping iterations.
//
// NOTES
//   - setup() runs once: it creates 50 short URLs, then snapshots /metrics
//     AFTER creation so setup traffic is excluded from teardown's deltas.
//   - 80/20: codes[0] is the hot code (80% of redirect requests); the other 49
//     codes share the remaining 20%.
//   - k6 treats 2xx and 3xx as non-failed for http_req_failed. With
//     redirects: 0 the 302 is handed back to the script instead of being
//     followed, so it is not counted as failed; 4xx/5xx (404, 429, 503) and
//     network errors are. The explicit check is the authoritative 302 assertion.
//   - Per-step stats appear in the end-of-test summary as scenario-tagged
//     sub-metrics because thresholds reference them, e.g.
//     `http_req_duration{scenario:redirect_5k}` (med = p50).
//   - Single-IP load generation relies on the compose settings in .env.example that raise the
//     redirect token-bucket limits (100,000 burst, 100,000 tokens/s refill).
//   - teardown() reports whole-run deltas in one line:
//       CACHE_HIT_RATE=<pct>% hits_delta=<h> misses_delta=<m> \
//         rate_limit_exceeded_delta=<rl> analytics_dropped_delta=<ad>

import http from 'k6/http';
import { check, sleep } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const CODE_COUNT = 50; // 1 hot + 49 warm

export const options = {
  discardResponseBodies: true,
  redirects: 0,
  userAgent: 'k6-shortener-loadtest/1.0',
  // med = p50; needed alongside p(95)/p(99) to fill the benchmark tables.
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  scenarios: {
    redirect_5k: {
      executor: 'constant-arrival-rate',
      exec: 'redirect',
      startTime: '0s',
      rate: 5000,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 400,
      maxVUs: 2000,
      gracefulStop: '20s',
    },
    redirect_7_5k: {
      executor: 'constant-arrival-rate',
      exec: 'redirect',
      startTime: '30s',
      rate: 7500,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 600,
      maxVUs: 3000,
      gracefulStop: '20s',
    },
    redirect_10k: {
      executor: 'constant-arrival-rate',
      exec: 'redirect',
      startTime: '60s',
      rate: 10000,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 800,
      maxVUs: 4000,
      gracefulStop: '20s',
    },
  },
  thresholds: {
    // Hard generator-saturation gate across all steps: zero dropped iterations.
    dropped_iterations: ['count==0'],
    http_req_failed: ['rate<0.02'],
    checks: ['rate>0.98'],
    'http_req_failed{scenario:redirect_5k}': ['rate<0.02'],
    'http_req_failed{scenario:redirect_7_5k}': ['rate<0.02'],
    'http_req_failed{scenario:redirect_10k}': ['rate<0.02'],
    'http_req_duration{name:redirect}': ['p(95)<300', 'p(99)<800'],
    // Scenario-tagged thresholds also make k6 print per-step stats in the summary.
    'http_req_duration{scenario:redirect_5k}': ['p(95)<300', 'p(99)<800'],
    'http_req_duration{scenario:redirect_7_5k}': ['p(95)<300', 'p(99)<800'],
    'http_req_duration{scenario:redirect_10k}': ['p(95)<300', 'p(99)<800'],
  },
};

// ---------------------------------------------------------------------------
// Prometheus /metrics helpers (duplicated per script so each file is standalone)
// ---------------------------------------------------------------------------

// <metric_name>[{labels}] <value>[ <timestamp>][ # exemplar ...]
const SAMPLE_RE = /^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+(\S+)/;

function truncate(text, max) {
  if (typeof text !== 'string') {
    return '';
  }
  return text.length > max ? text.slice(0, max) + '...' : text;
}

// Scrape /metrics and reduce every sample line to per-metric sums. Labels are
// tolerated: cache_hits_total{route="redirect"} and a bare cache_hits_total
// both work. Returns null if the scrape fails; never throws.
function scrapeMetrics() {
  let res;
  try {
    res = http.get(BASE_URL + '/metrics', {
      // setup/teardown run under discardResponseBodies: true, so ask for text
      // explicitly to get the body back.
      responseType: 'text',
      tags: { name: 'metrics_scrape' },
    });
  } catch (e) {
    console.warn('WARN: GET /metrics threw: ' + e);
    return null;
  }
  if (res.status !== 200 || typeof res.body !== 'string') {
    console.warn('WARN: GET /metrics returned status ' + res.status + '; metrics unavailable');
    return null;
  }
  const sums = {}; // metric name -> sum across every label set
  const redirectSums = {}; // metric name -> sum across series with route="redirect"
  const lines = res.body.split('\n');
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i].trim();
    if (line === '' || line.charAt(0) === '#') {
      continue;
    }
    const m = SAMPLE_RE.exec(line);
    if (!m) {
      continue;
    }
    const name = m[1];
    const labels = m[2] || '';
    const value = parseFloat(m[3]);
    if (isNaN(value)) {
      continue;
    }
    sums[name] = (sums[name] || 0) + value;
    if (labels.indexOf('route="redirect"') !== -1) {
      redirectSums[name] = (redirectSums[name] || 0) + value;
    }
  }
  return { sums: sums, redirectSums: redirectSums };
}

function pick(src, name) {
  return Object.prototype.hasOwnProperty.call(src, name) ? src[name] : null;
}

// Counters teardown needs. Missing metrics become null instead of throwing.
function snapshotMetrics() {
  const m = scrapeMetrics();
  if (!m) {
    return null;
  }
  let rl = pick(m.redirectSums, 'rate_limit_exceeded_total');
  if (rl === null) {
    rl = pick(m.sums, 'rate_limit_exceeded_total');
  }
  return {
    cache_hits: pick(m.sums, 'cache_hits_total'),
    cache_misses: pick(m.sums, 'cache_misses_total'),
    rate_limit_exceeded: rl,
    analytics_dropped: pick(m.sums, 'analytics_dropped_total'),
  };
}

function delta(before, after) {
  if (before === null || before === undefined || after === null || after === undefined) {
    return null;
  }
  return after - before;
}

function fmt(value) {
  return value === null ? 'n/a' : String(value);
}

function warnMissingFields(label, snap) {
  if (!snap) {
    console.warn('WARN: ' + label + ' /metrics scrape failed');
    return;
  }
  const missing = [];
  if (snap.cache_hits === null) {
    missing.push('cache_hits_total');
  }
  if (snap.cache_misses === null) {
    missing.push('cache_misses_total');
  }
  if (snap.rate_limit_exceeded === null) {
    missing.push('rate_limit_exceeded_total');
  }
  if (snap.analytics_dropped === null) {
    missing.push('analytics_dropped_total');
  }
  if (missing.length > 0) {
    console.warn('WARN: ' + label + ' /metrics is missing: ' + missing.join(', '));
  }
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

export function setup() {
  const codes = [];
  const runId = Date.now().toString(36) + '-' + Math.floor(Math.random() * 1e6).toString(36);
  for (let i = 0; i < CODE_COUNT; i++) {
    const payload = JSON.stringify({ url: 'https://example.com/loadtest/' + runId + '/' + i });
    let res = null;
    for (let attempt = 0; attempt < 5; attempt++) {
      res = http.post(BASE_URL + '/api/v1/shorten', payload, {
        headers: { 'Content-Type': 'application/json' },
        responseType: 'text', // override discardResponseBodies to read the JSON body
        tags: { name: 'setup_shorten' },
      });
      if (res.status === 201) {
        break;
      }
      if (res.status === 429) {
        sleep(0.5); // shorten is fail_closed sliding-window limited; back off and retry
        continue;
      }
      break;
    }
    if (!res || res.status !== 201) {
      throw new Error(
        'setup failed: POST /api/v1/shorten #' + i + ' returned ' +
        (res ? res.status : 'no response') + '; body=' + truncate(res && res.body, 200)
      );
    }
    let parsed = null;
    try {
      parsed = JSON.parse(res.body);
    } catch (e) {
      parsed = null;
    }
    if (!parsed || typeof parsed.code !== 'string' || parsed.code === '') {
      throw new Error(
        'setup failed: shorten #' + i + ' returned 201 without a JSON "code" field; body=' +
        truncate(res.body, 200)
      );
    }
    codes.push(parsed.code);
  }

  const baseline = snapshotMetrics();
  warnMissingFields('baseline', baseline);
  return {
    codes: codes,
    hot: codes[0],
    warm: codes.slice(1),
    baseline: baseline,
  };
}

export function redirect(data) {
  if (!data || !data.hot || !data.warm || data.warm.length === 0) {
    throw new Error('redirect: setup data is missing codes');
  }
  // 80/20 hot-key distribution: one hot code takes 80%, the warm pool 20%.
  const code = Math.random() < 0.8
    ? data.hot
    : data.warm[Math.floor(Math.random() * data.warm.length)];

  const res = http.get(BASE_URL + '/' + code, {
    redirects: 0,
    tags: { name: 'redirect' },
  });
  check(res, {
    'status is 302': function (r) {
      return r.status === 302;
    },
  });
}

export function teardown(data) {
  const base = data && data.baseline ? data.baseline : null;
  if (!base) {
    console.warn('WARN: teardown has no baseline snapshot; cache hit rate and deltas unavailable');
    return;
  }
  const end = snapshotMetrics();
  if (!end) {
    console.warn('WARN: teardown could not scrape /metrics; cache hit rate and deltas unavailable');
    return;
  }
  const hits = delta(base.cache_hits, end.cache_hits);
  const misses = delta(base.cache_misses, end.cache_misses);
  const rl = delta(base.rate_limit_exceeded, end.rate_limit_exceeded);
  const dropped = delta(base.analytics_dropped, end.analytics_dropped);

  const missing = [];
  if (hits === null) {
    missing.push('cache_hits_total');
  }
  if (misses === null) {
    missing.push('cache_misses_total');
  }
  if (rl === null) {
    missing.push('rate_limit_exceeded_total');
  }
  if (dropped === null) {
    missing.push('analytics_dropped_total');
  }
  if (missing.length > 0) {
    console.warn('WARN: teardown could not compute deltas for: ' + missing.join(', '));
  }

  let negative = false;
  const values = [hits, misses, rl, dropped];
  for (let i = 0; i < values.length; i++) {
    if (values[i] !== null && values[i] < 0) {
      negative = true;
    }
  }
  if (negative) {
    console.warn('WARN: a counter decreased during the run; the stack may have restarted or metrics were reset');
  }

  let hitRate = 'n/a';
  if (hits !== null && misses !== null) {
    const total = hits + misses;
    if (total > 0) {
      hitRate = ((100 * hits) / total).toFixed(2);
    } else {
      console.warn('WARN: cache_hits_total + cache_misses_total delta is 0; hit rate undefined');
    }
  }

  console.log(
    'CACHE_HIT_RATE=' + hitRate + '% hits_delta=' + fmt(hits) + ' misses_delta=' + fmt(misses) +
    ' rate_limit_exceeded_delta=' + fmt(rl) + ' analytics_dropped_delta=' + fmt(dropped)
  );
}
