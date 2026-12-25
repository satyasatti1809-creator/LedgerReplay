import http from "k6/http";
import { check } from "k6";
import exec from "k6/execution";
export const options = {
  scenarios: {
    writes: {
      executor: "constant-arrival-rate",
      rate: Number(__ENV.RATE || 30),
      timeUnit: "1s",
      duration: __ENV.DURATION || "30s",
      preAllocatedVUs: Number(__ENV.VUS || 20),
      maxVUs: 150,
    },
  },
  thresholds: {
    http_req_duration: ["p(95)<140"],
    http_req_failed: ["rate<0.01"],
    dropped_iterations: ["count==0"],
    checks: ["rate==1"],
  },
};
export function setup() {
  return Date.now().toString();
}
export default function (prefix) {
  const id = "bench-" + prefix + "-" + exec.scenario.iterationInTest;
  const port = Number(__ENV.PORT || 8080);
  const result = http.post(
    "http://127.0.0.1:" + port + "/api/transfers",
    JSON.stringify({ id, cents: 100 }),
    { headers: { "Content-Type": "application/json" } },
  );
  check(result, {
    "new posting": (r) =>
      r.status === 200 && r.json().state === "posted" && !r.json().replay,
  });
}
