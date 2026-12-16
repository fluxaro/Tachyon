import http from "k6/http";
import { check } from "k6";
import { Trend } from "k6/metrics";

const ttftTrend = new Trend("ttft_ms", true);

export const options = {
  stages: [
    { duration: "15s", target: 10 },
    { duration: "30s", target: 100 },
    { duration: "30s", target: 200 },
    { duration: "15s", target: 0 }
  ],
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<5000", "p(99)<8000"],
    ttft_ms: ["p(95)<500", "p(99)<1000"]
  }
};

const TARGET_URL = __ENV.TARGET_URL || "http://127.0.0.1:8080";
const TACHYON_KEY = __ENV.TACHYON_KEY || "";
const MODEL = __ENV.MODEL || "gpt-4o";

export default function () {
  const headers = { "Content-Type": "application/json" };
  if (TACHYON_KEY) {
    headers["Authorization"] = `Bearer ${TACHYON_KEY}`;
  }
  const start = Date.now();
  const res = http.post(
    `${TARGET_URL}/v1/chat/completions`,
    JSON.stringify({
      model: MODEL,
      stream: true,
      messages: [{ role: "user", content: "Benchmark streaming request" }]
    }),
    { headers }
  );
  check(res, {
    "status is 200": (r) => r.status === 200,
    "contains DONE": (r) => r.body && r.body.includes("[DONE]")
  });
  if (res.status === 200 && res.body) {
    const firstData = res.body.indexOf("data:");
    if (firstData >= 0) {
      ttftTrend.add(res.timings.waiting || Date.now() - start);
    }
  }
}
