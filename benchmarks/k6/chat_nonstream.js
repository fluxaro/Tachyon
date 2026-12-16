import http from "k6/http";
import { check } from "k6";

export const options = {
  stages: [
    { duration: "15s", target: 10 },
    { duration: "30s", target: 100 },
    { duration: "30s", target: 200 },
    { duration: "15s", target: 0 }
  ],
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<1000", "p(99)<2000"]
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
  const res = http.post(
    `${TARGET_URL}/v1/chat/completions`,
    JSON.stringify({
      model: MODEL,
      stream: false,
      messages: [{ role: "user", content: "Benchmark non-stream request" }]
    }),
    { headers }
  );
  check(res, {
    "status is 200": (r) => r.status === 200
  });
}
