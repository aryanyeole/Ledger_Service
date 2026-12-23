// Idempotency fast-path hit rate under replay load (D-174, docs/observability/measurements.md). Run by
// scripts/bench-idempotency.ps1 as grafana/k6:2.3.0 on the Compose network against ledger-api:8080.
//
// MODE=seed (unmeasured): setup() creates two CUSTOMER accounts per VU and funds each with one keyed deposit; the
// account ids go to OUT_DIR/accounts.json (handleSummary writes setup_data).
// MODE=measure: reads accounts.json at init and does no setup work. Each VU transfers between its own two accounts
// only (no shared hot rows). Per iteration, from the VU's seeded generator: with probability REPLAY_PERCENT, once the
// VU has a completed key, it replays one of its own completed keys (picked uniformly) with the identical request
// body; otherwise it sends a transfer with a fresh key. A replay must match its original's status, body,
// Content-Type and Location exactly (D-044, D-063, D-139); the body is compared as text, which for this ASCII JSON
// is byte identity. Replays never change the body, so a 422 is an unexpected status like any other non-201.
//
// replays_sent is the hit rate's denominator. Thresholds fail the run (k6 exit 99) on any replay that differs, any
// unexpected status and any request without a response. Money is BigInt minor units or the API's string (D-011).
// Keys are t15-<RUN_ID>-<vu>-<n>: the text differs per run, the sequence of choices doesn't (same SEED).

import http from "k6/http";
import { Counter } from "k6/metrics";

const MODE = __ENV.MODE || "measure";
const BASE_URL = __ENV.BASE_URL || "http://ledger-api:8080";
const API_KEY = __ENV.API_KEY;
const VUS = parseInt(__ENV.VUS || "2", 10);
const SEED = parseInt(__ENV.SEED || "42", 10);
const RUN_ID = __ENV.RUN_ID || "dev";
const REPLAY_PERCENT = parseInt(__ENV.REPLAY_PERCENT || "50", 10);
const START_BALANCE = __ENV.START_BALANCE || "1000000.00";
const OUT_DIR = __ENV.OUT_DIR || "/out";

if (MODE !== "seed" && MODE !== "measure") {
  throw new Error(`MODE must be seed or measure, not ${MODE}`);
}
if (!(REPLAY_PERCENT >= 0 && REPLAY_PERCENT <= 100)) {
  throw new Error(`REPLAY_PERCENT must be 0-100, not ${__ENV.REPLAY_PERCENT}`);
}
const ACCOUNTS = MODE === "measure" ? JSON.parse(open(`${OUT_DIR}/accounts.json`)) : null;

export const options = MODE === "seed"
  ? {
    scenarios: { seed: { executor: "shared-iterations", vus: 1, iterations: 1 } },
    setupTimeout: "120s",
  }
  : {
    scenarios: { replay: { executor: "constant-vus", vus: VUS, duration: __ENV.DURATION || "30s" } },
    thresholds: {
      replay_differs: ["count==0"],
      unexpected_status: ["count==0"],
      no_response: ["count==0"],
    },
  };

const freshKeysSent = new Counter("fresh_keys_sent");
const replaysSent = new Counter("replays_sent");
const replayDiffers = new Counter("replay_differs");
// Which comparison failed (a replay can fail several); replay_differs counts replays.
const differsBy = {
  status: new Counter("replay_differs_status"),
  body: new Counter("replay_differs_body"),
  contentType: new Counter("replay_differs_content_type"),
  location: new Counter("replay_differs_location"),
};
const unexpectedStatus = new Counter("unexpected_status");
const noResponse = new Counter("no_response");

function params(key) {
  return {
    headers: { "Content-Type": "application/json", "X-Api-Key": API_KEY, "Idempotency-Key": key },
    tags: { name: "api" },
  };
}

function header(res, name) {
  const v = res.headers[name];
  return v === undefined ? null : v;
}

function mulberry32(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

// 1..999 minor units as the API's decimal string, from BigInt only.
function amountString(minor) {
  const cents = minor % 100n;
  return `${minor / 100n}.${cents < 10n ? "0" : ""}${cents}`;
}

export function setup() {
  if (!API_KEY) {
    throw new Error("API_KEY is required");
  }
  if (MODE !== "seed") {
    return {};
  }
  const accounts = [];
  for (let vu = 1; vu <= VUS; vu++) {
    const ids = [];
    for (const side of ["a", "b"]) {
      const account = http.post(`${BASE_URL}/v1/accounts`,
        JSON.stringify({ name: `t15-${RUN_ID}-${vu}-${side}`, type: "CUSTOMER" }),
        { headers: { "Content-Type": "application/json", "X-Api-Key": API_KEY } });
      if (account.status !== 201) {
        throw new Error(`create account: ${account.status} ${account.body}`);
      }
      const id = account.json("account_id");
      const deposit = http.post(`${BASE_URL}/v1/deposits`, JSON.stringify({ account_id: id, amount: START_BALANCE }),
        params(`t15-${RUN_ID}-seed-${vu}-${side}`));
      if (deposit.status !== 201) {
        throw new Error(`fund account: ${deposit.status} ${deposit.body}`);
      }
      ids.push(id);
    }
    accounts.push({ vu, a: ids[0], b: ids[1] });
  }
  console.log(`T15 seed run=${RUN_ID} vus=${VUS} startBalance=${START_BALANCE}`);
  return { accounts };
}

let state = null;

function vuState() {
  if (state === null) {
    const mine = ACCOUNTS.accounts.find((x) => x.vu === __VU);
    if (!mine) {
      throw new Error(`no seeded accounts for VU ${__VU}`);
    }
    state = { a: mine.a, b: mine.b, rng: mulberry32(SEED * 1000 + __VU), n: 0, completed: [], differsLogged: 0 };
  }
  return state;
}

function fresh(s) {
  s.n += 1;
  const key = `t15-${RUN_ID}-${__VU}-${s.n}`;
  const minor = BigInt(1 + Math.floor(s.rng() * 999));
  const forward = s.n % 2 === 1;
  const body = JSON.stringify({
    from_account_id: forward ? s.a : s.b,
    to_account_id: forward ? s.b : s.a,
    amount: amountString(minor),
  });
  freshKeysSent.add(1);
  const res = http.post(`${BASE_URL}/v1/transfers`, body, params(key));
  if (res.status === 0) {
    noResponse.add(1);
    return;
  }
  if (res.status !== 201) {
    unexpectedStatus.add(1);
    console.error(`fresh ${key}: status ${res.status} ${res.body}`);
    return;
  }
  s.completed.push({
    key, body, status: res.status, text: res.body,
    contentType: header(res, "Content-Type"), location: header(res, "Location"),
  });
}

function replay(s) {
  const o = s.completed[Math.floor(s.rng() * s.completed.length)];
  replaysSent.add(1);
  const res = http.post(`${BASE_URL}/v1/transfers`, o.body, params(o.key));
  if (res.status === 0) {
    noResponse.add(1);
    return;
  }
  const diffs = [];
  if (res.status !== o.status) {
    differsBy.status.add(1);
    diffs.push(`status ${res.status} vs ${o.status}`);
  }
  if (res.body !== o.text) {
    differsBy.body.add(1);
    diffs.push("body");
  }
  if (header(res, "Content-Type") !== o.contentType) {
    differsBy.contentType.add(1);
    diffs.push(`Content-Type ${header(res, "Content-Type")} vs ${o.contentType}`);
  }
  if (header(res, "Location") !== o.location) {
    differsBy.location.add(1);
    diffs.push(`Location ${header(res, "Location")} vs ${o.location}`);
  }
  if (diffs.length > 0) {
    replayDiffers.add(1);
    if (res.status !== 201) {
      unexpectedStatus.add(1);
    }
    if (s.differsLogged < 5) {
      s.differsLogged += 1;
      console.error(`replay ${o.key} differs: ${diffs.join("; ")}; original ${o.text}; replay ${res.body}`);
    }
  }
}

export default function () {
  if (MODE === "seed") {
    return;
  }
  const s = vuState();
  if (s.completed.length > 0 && s.rng() * 100 < REPLAY_PERCENT) {
    replay(s);
  } else {
    fresh(s);
  }
}

function count(data, name) {
  const m = data.metrics[name];
  return m ? m.values.count : 0;
}

export function handleSummary(data) {
  if (MODE === "seed") {
    return {
      [`${OUT_DIR}/accounts.json`]: JSON.stringify(data.setup_data, null, 2) + "\n",
      stdout: `T15 seed: ${data.setup_data && data.setup_data.accounts ? data.setup_data.accounts.length : 0} VUs' accounts written\n`,
    };
  }
  const line = ["fresh_keys_sent", "replays_sent", "replay_differs", "replay_differs_status", "replay_differs_body",
    "replay_differs_content_type", "replay_differs_location", "unexpected_status", "no_response"]
    .map((n) => `${n}=${count(data, n)}`).join(" ");
  const reqs = data.metrics.http_reqs ? data.metrics.http_reqs.values : { count: 0, rate: 0 };
  return {
    [`${OUT_DIR}/k6-summary.json`]: JSON.stringify(data, null, 2) + "\n",
    stdout: `T15 measure run=${RUN_ID} vus=${VUS} replay_percent=${REPLAY_PERCENT} seed=${SEED}: ${line} ` +
      `http_reqs=${reqs.count} rate=${reqs.rate.toFixed(2)}/s\n`,
  };
}
