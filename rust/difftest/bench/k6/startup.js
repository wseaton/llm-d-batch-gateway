// Polls one gateway's /health and /ready from the stack network until both
// answer 200 and records the wall clock time of each first 200.
// handleSummary prints {"health_epoch_ms", "ready_epoch_ms", "polls"}.

import http from "k6/http";
import { sleep } from "k6";
import { Counter, Trend } from "k6/metrics";

const HEALTH_URL = __ENV.HEALTH_URL;
const READY_URL = __ENV.READY_URL;
const TIMEOUT_MS = parseInt(__ENV.TIMEOUT_MS, 10);

const healthAt = new Trend("health_epoch_ms");
const readyAt = new Trend("ready_epoch_ms");
const polls = new Counter("polls");

export const options = {
  vus: 1,
  iterations: 1,
  dns: { ttl: "0", select: "first", policy: "preferIPv4" },
  summaryTrendStats: ["min", "count"],
};

function ok(url) {
  return http.get(url, { timeout: "50ms" }).status === 200;
}

export default function () {
  console.log("polling");
  const deadline = Date.now() + TIMEOUT_MS;
  let health = null;
  let ready = null;
  while ((health === null || ready === null) && Date.now() < deadline) {
    if (health === null && ok(HEALTH_URL)) {
      health = Date.now();
      healthAt.add(health);
    }
    if (ready === null && ok(READY_URL)) {
      ready = Date.now();
      readyAt.add(ready);
    }
    polls.add(1);
    sleep(0.002);
  }
}

export function handleSummary(data) {
  const first = (name) => (data.metrics[name] ? data.metrics[name].values.min : null);
  return {
    stdout: JSON.stringify({
      health_epoch_ms: first("health_epoch_ms"),
      ready_epoch_ms: first("ready_epoch_ms"),
      polls: data.metrics.polls ? data.metrics.polls.values.count : 0,
    }),
  };
}
