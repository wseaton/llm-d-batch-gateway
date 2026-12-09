// One end-to-end batch: upload an input file of LINES requests (not timed),
// create the batch and poll it every POLL_MS until a terminal status, then
// download the output and error files. The clock runs from the create request
// to the first poll that shows a terminal status, as in gwbench/batch.py.
// Prints one line "BENCH_BATCH {json}" (run k6 with --log-format raw).

import http from "k6/http";
import { sleep } from "k6";

const BASE = __ENV.BASE_URL;
const TENANT_HEADER = __ENV.TENANT_HEADER;
const TENANT = __ENV.TENANT;
const LINES = parseInt(__ENV.LINES, 10);
const MODEL = __ENV.MODEL;
const ENDPOINT = __ENV.ENDPOINT || "/v1/completions";
const MAX_TOKENS = parseInt(__ENV.MAX_TOKENS || "400", 10);
const POLL_MS = parseInt(__ENV.POLL_MS || "100", 10);
const TIMEOUT_S = parseInt(__ENV.TIMEOUT_S, 10);
const TERMINAL = new Set(["completed", "failed", "expired", "cancelled"]);
const PROMPTS = [
  "Difftest prompt alpha. Explain in one sentence why a gateway rewrite needs differential tests against the reference.",
  "Difftest prompt bravo. Name one property that makes an inference target useful for gateway testing.",
  "Difftest prompt charlie. Describe what a batch output file contains for each successful request line.",
  "Difftest prompt delta. State what happens to request lines that fail while a batch is processed.",
  "Difftest prompt echo. Give a short reason to keep tenant isolation tests in every gateway suite.",
  "Difftest prompt foxtrot. Explain what cursor pagination means for a list endpoint in two sentences.",
];

export const options = {
  discardResponseBodies: false,
  scenarios: {
    batch: { executor: "shared-iterations", vus: 1, iterations: 1, maxDuration: `${TIMEOUT_S + 120}s` },
  },
};

function headers(extra) {
  return Object.assign({ [TENANT_HEADER]: TENANT }, extra || {});
}

function inputFile() {
  const rows = [];
  for (let i = 0; i < LINES; i++) {
    const prompt = PROMPTS[i % PROMPTS.length];
    const body =
      ENDPOINT === "/v1/chat/completions"
        ? { model: MODEL, messages: [{ role: "user", content: prompt }], max_tokens: MAX_TOKENS }
        : { model: MODEL, prompt, max_tokens: MAX_TOKENS };
    rows.push(JSON.stringify({ custom_id: `line-${String(i).padStart(6, "0")}`, method: "POST", url: ENDPOINT, body }));
  }
  return rows.join("\n") + "\n";
}

function must(res, what) {
  if (res.status < 200 || res.status >= 300) {
    throw new Error(`${what}: HTTP ${res.status} ${String(res.body).slice(0, 500)}`);
  }
  return res.json();
}

function fileStats(fileId) {
  const stats = { lines: 0, prompt_tokens: 0, completion_tokens: 0 };
  if (!fileId) {
    return stats;
  }
  const res = http.get(`${BASE}/v1/files/${fileId}/content`, { headers: headers(), timeout: "300s" });
  if (res.status !== 200) {
    throw new Error(`file ${fileId} content: HTTP ${res.status}`);
  }
  for (const line of String(res.body).split("\n")) {
    if (!line.trim()) {
      continue;
    }
    stats.lines++;
    const usage = (((JSON.parse(line).response || {}).body || {}).usage) || {};
    stats.prompt_tokens += usage.prompt_tokens || 0;
    stats.completion_tokens += usage.completion_tokens || 0;
  }
  return stats;
}

export default function () {
  const result = { lines: LINES, endpoint: ENDPOINT, model: MODEL, polls: 0, error: null };
  try {
    const boundary = `bench${Math.random().toString(16).slice(2)}`;
    const form =
      `--${boundary}\r\nContent-Disposition: form-data; name="purpose"\r\n\r\nbatch\r\n` +
      `--${boundary}\r\nContent-Disposition: form-data; name="file"; filename="input.jsonl"\r\n` +
      `Content-Type: application/jsonl\r\n\r\n${inputFile()}\r\n--${boundary}--\r\n`;
    const file = must(
      http.post(`${BASE}/v1/files`, form, {
        headers: headers({ "Content-Type": `multipart/form-data; boundary=${boundary}` }),
        timeout: "300s",
      }),
      "upload",
    );
    const started = Date.now();
    let batch = must(
      http.post(
        `${BASE}/v1/batches`,
        JSON.stringify({ input_file_id: file.id, endpoint: ENDPOINT, completion_window: "24h" }),
        { headers: headers({ "Content-Type": "application/json" }) },
      ),
      "create",
    );
    result.create_ms = Date.now() - started;
    result.batch_id = batch.id;
    while (!TERMINAL.has(String(batch.status))) {
      if ((Date.now() - started) / 1000 > TIMEOUT_S) {
        throw new Error(`batch ${batch.id} not terminal after ${TIMEOUT_S}s: ${batch.status}`);
      }
      sleep(POLL_MS / 1000);
      batch = must(http.get(`${BASE}/v1/batches/${batch.id}`, { headers: headers() }), "poll");
      result.polls++;
    }
    result.wall_ms = Date.now() - started;
    result.status = String(batch.status);
    result.request_counts = batch.request_counts || {};
    result.server_timestamps = {};
    for (const [key, value] of Object.entries(batch)) {
      if (key.endsWith("_at") && typeof value === "number") {
        result.server_timestamps[key] = value;
      }
    }
    result.output = fileStats(batch.output_file_id);
    result.errors = fileStats(batch.error_file_id);
  } catch (error) {
    result.error = String(error).slice(0, 2000);
  }
  console.log(`BENCH_BATCH ${JSON.stringify(result)}`);
}

export function handleSummary() {
  return {};
}
