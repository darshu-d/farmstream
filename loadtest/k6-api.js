// k6 load test for the FarmStream API: REST history queries plus WebSocket subscribers.
//
//   docker run --rm --network host -v "$PWD/loadtest:/scripts" grafana/k6:0.55.0 run \
//     -e BASE=http://localhost:8000 -e RPS=500 -e WS_CLIENTS=200 /scripts/k6-api.js
//
// The API rate-limits per client IP. Every k6 request comes from one IP, so start the
// API with a high limit for this test (RATE_LIMIT_PER_MIN=1000000).
import http from "k6/http";
import ws from "k6/ws";
import { check } from "k6";
import { Counter, Trend } from "k6/metrics";

const BASE = __ENV.BASE || "http://localhost:8000";
const WS_BASE = BASE.replace(/^http/, "ws");
const RPS = parseInt(__ENV.RPS || "500");
const WS_CLIENTS = parseInt(__ENV.WS_CLIENTS || "200");
const DURATION = __ENV.DURATION || "60s";
const FARMS = parseInt(__ENV.FARMS || "50");
const SENSORS = parseInt(__ENV.SENSORS || "5000");

const wsMessages = new Counter("ws_messages_received");
const wsSnapshotAge = new Trend("ws_snapshot_age_ms", true);

const scenarios = {
    rest: {
      executor: "constant-arrival-rate",
      exec: "rest",
      rate: RPS,
      timeUnit: "1s",
      duration: DURATION,
      preAllocatedVUs: 100,
      maxVUs: 400,
    },
};
if (WS_CLIENTS > 0) {
  scenarios.websockets = { executor: "constant-vus", exec: "live", vus: WS_CLIENTS, duration: DURATION };
}

export const options = {
  scenarios,
  thresholds: {
    "http_req_failed{scenario:rest}": ["rate<0.01"],
    "http_req_duration{scenario:rest}": ["p(95)<250"],
  },
};

const pad = (n, w) => String(n).padStart(w, "0");
const pick = (n) => Math.floor(Math.random() * n);

export function rest() {
  const r = Math.random();
  let res;
  if (r < 0.2) {
    res = http.get(`${BASE}/api/farms`, { tags: { name: "farms" } });
  } else if (r < 0.6) {
    res = http.get(`${BASE}/api/farms/farm-${pad(pick(FARMS), 3)}/history?minutes=60`, { tags: { name: "farm_history" } });
  } else if (r < 0.8) {
    res = http.get(`${BASE}/api/sensors/s-${pad(pick(SENSORS), 6)}/history?minutes=30`, { tags: { name: "sensor_history" } });
  } else {
    res = http.get(`${BASE}/api/alerts?limit=50`, { tags: { name: "alerts" } });
  }
  check(res, { "status 200": (x) => x.status === 200 });
}

export function live() {
  const farm = Math.random() < 0.5 ? `?farm_id=farm-${pad(pick(FARMS), 3)}` : "";
  const res = ws.connect(`${WS_BASE}/ws/live${farm}`, {}, (socket) => {
    socket.on("message", (data) => {
      wsMessages.add(1);
      const msg = JSON.parse(data);
      if (msg.type === "snapshot") wsSnapshotAge.add(Date.now() - msg.ts);
    });
    socket.setTimeout(() => socket.close(), 30000);
  });
  check(res, { "ws upgraded": (r) => r && r.status === 101 });
}
