import http from "k6/http";
import exec from "k6/execution";
import { check } from "k6";
import { Trend, Counter } from "k6/metrics";

const writes = new Trend("write_latency", true);
const cached = new Trend("replay_latency", true);
const posted = new Counter("posted");
const replayed = new Counter("replayed");

const common = {
  executor: "constant-arrival-rate",
  duration: "30s",
  timeUnit: "1s",
};
export const options = {
  scenarios: {
    charges: {
      ...common,
      exec: "charge",
      rate: 450,
      preAllocatedVUs: 120,
      maxVUs: 180,
    },
    retries: {
      ...common,
      exec: "retry",
      rate: 25,
      preAllocatedVUs: 20,
      maxVUs: 30,
    },
  },
  thresholds: {
    write_latency: ["p(95)<140"],
    dropped_iterations: ["count==0"],
    checks: ["rate==1"],
    http_req_failed: ["rate==0"],
    posted: ["count>=13499"],
    replayed: ["count>=749"],
  },
};

function send(body) {
  return http.post(
    "http://127.0.0.1:8080/api/transfers",
    JSON.stringify(body),
    {
      headers: { "Content-Type": "application/json" },
      timeout: "5s",
    },
  );
}

export function charge() {
  const id = "measured-" + exec.scenario.iterationInTest;
  const r = send({ id, cents: 100 });
  writes.add(r.timings.duration);
  posted.add(
    check(r, {
      "fresh charge": (res) =>
        res.status === 200 &&
        res.json("id") === id &&
        res.json("state") === "posted" &&
        res.json("replay") === false,
    })
      ? 1
      : 0,
  );
}

export function retry() {
  const r = send({ id: "cache-refund", refundOf: "cache-charge", cents: 200 });
  cached.add(r.timings.duration);
  replayed.add(
    check(r, {
      "terminal refund replay": (res) =>
        res.status === 200 &&
        res.json("state") === "posted" &&
        res.json("replay") === true,
    })
      ? 1
      : 0,
  );
}

export function handleSummary(data) {
  const metrics = {};
  for (const name of [
    "posted",
    "replayed",
    "write_latency",
    "replay_latency",
    "http_req_failed",
    "dropped_iterations",
    "checks",
    "http_reqs",
  ]) {
    metrics[name] = data.metrics[name]?.values ?? {};
  }
  const json = JSON.stringify(metrics, null, 2) + "\n";
  return { stdout: json, "results/k6.json": json };
}
