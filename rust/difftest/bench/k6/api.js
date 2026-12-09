// One API benchmark run: a warm-up and a measured phase at a fixed number of
// virtual users against one operation of one gateway. Only the measured
// phase records op_* metrics. handleSummary prints one JSON object on stdout.

import http from "k6/http";
import exec from "k6/execution";
import { Counter, Trend } from "k6/metrics";

const BASE = __ENV.BASE_URL;
const TENANT_HEADER = __ENV.TENANT_HEADER;
const TENANT = __ENV.TENANT;
const OP = __ENV.OP;
const VUS = parseInt(__ENV.VUS, 10);
const WARMUP_S = parseInt(__ENV.WARMUP_S, 10);
const DURATION_S = parseInt(__ENV.DURATION_S, 10);
const SMALL_BYTES = parseInt(__ENV.SMALL_BYTES, 10);
const LARGE_BYTES = parseInt(__ENV.LARGE_BYTES, 10);
const SEED_FILES = parseInt(__ENV.SEED_FILES, 10);
const SEED_BATCHES = parseInt(__ENV.SEED_BATCHES, 10);
const LIST_LIMIT = parseInt(__ENV.LIST_LIMIT, 10);
const MODEL = __ENV.MODEL;

const STATUSES = [0, 200, 201, 202, 204, 400, 401, 403, 404, 405, 408, 409, 413, 415, 422, 429, 500, 502, 503, 504];
const BUCKET_EDGES_MS = [];
for (let k = -4; k <= 28; k++) {
  BUCKET_EDGES_MS.push(Math.round(Math.pow(2, k / 2) * 1000) / 1000);
}

const opDuration = new Trend("op_duration", true);
const opStart = new Trend("op_start_ms");
const opEnd = new Trend("op_end_ms");
const opStatus = {};
for (const code of STATUSES) {
  opStatus[code] = new Counter(`op_status_${code}`);
}
const opStatusOther = new Counter("op_status_other");
const opBuckets = BUCKET_EDGES_MS.map((_, i) => new Counter(`op_bucket_${i}`));
const opBucketOverflow = new Counter("op_bucket_overflow");

export const options = {
  discardResponseBodies: false,
  summaryTrendStats: ["count", "min", "med", "p(90)", "p(99)", "max", "avg"],
  setupTimeout: "120s",
  scenarios: {
    warmup: {
      executor: "constant-vus",
      vus: VUS,
      duration: `${WARMUP_S}s`,
      gracefulStop: "30s",
    },
    measure: {
      executor: "constant-vus",
      vus: VUS,
      duration: `${DURATION_S}s`,
      startTime: `${WARMUP_S}s`,
      gracefulStop: "60s",
    },
  },
};

function headers(extra) {
  return Object.assign({ [TENANT_HEADER]: TENANT }, extra || {});
}

function jsonl(bytes, tag) {
  const head = JSON.stringify({
    custom_id: `${tag}-0`,
    method: "POST",
    url: "/v1/completions",
    body: { model: MODEL, prompt: "", max_tokens: 16 },
  });
  const lineBytes = 1024;
  const lines = [];
  let total = 0;
  let i = 0;
  while (total < bytes) {
    const remaining = bytes - total;
    const target = Math.min(lineBytes, remaining);
    const pad = Math.max(0, target - head.length - String(i).length - 1);
    const line = JSON.stringify({
      custom_id: `${tag}-${i}`,
      method: "POST",
      url: "/v1/completions",
      body: { model: MODEL, prompt: "x".repeat(pad), max_tokens: 16 },
    });
    lines.push(line);
    total += line.length + 1;
    i++;
  }
  return lines.join("\n") + "\n";
}

function multipart(content, filename) {
  const boundary = `bench${Math.random().toString(16).slice(2)}`;
  const body =
    `--${boundary}\r\nContent-Disposition: form-data; name="purpose"\r\n\r\nbatch\r\n` +
    `--${boundary}\r\nContent-Disposition: form-data; name="file"; filename="${filename}"\r\n` +
    `Content-Type: application/jsonl\r\n\r\n${content}\r\n--${boundary}--\r\n`;
  return { body, contentType: `multipart/form-data; boundary=${boundary}` };
}

function upload(content, filename) {
  const form = multipart(content, filename);
  return http.post(`${BASE}/v1/files`, form.body, {
    headers: headers({ "Content-Type": form.contentType }),
    tags: { name: "upload" },
  });
}

function createBatch(inputFileId) {
  return http.post(
    `${BASE}/v1/batches`,
    JSON.stringify({ input_file_id: inputFileId, endpoint: "/v1/completions", completion_window: "24h" }),
    { headers: headers({ "Content-Type": "application/json" }), tags: { name: "batch_create" } },
  );
}

function mustId(res, what) {
  if (res.status !== 200 && res.status !== 201) {
    throw new Error(`${what}: HTTP ${res.status} ${String(res.body).slice(0, 300)}`);
  }
  return res.json("id");
}

function singleLine() {
  return (
    JSON.stringify({
      custom_id: "seed-0",
      method: "POST",
      url: "/v1/completions",
      body: { model: MODEL, prompt: "Difftest prompt alpha.", max_tokens: 16 },
    }) + "\n"
  );
}

export function setup() {
  const smallContent = jsonl(SMALL_BYTES, "seed");
  const files = [];
  for (let i = 0; i < SEED_FILES; i++) {
    files.push(mustId(upload(smallContent, `seed-${i}.jsonl`), "seed file upload"));
  }
  const inputFile = mustId(upload(singleLine(), "seed-input.jsonl"), "seed input upload");
  const batches = [];
  for (let i = 0; i < SEED_BATCHES; i++) {
    batches.push(mustId(createBatch(inputFile), "seed batch create"));
  }
  return { files, inputFile, batches };
}

let uploadBody = null;

function uploadContent() {
  if (uploadBody === null) {
    uploadBody = OP === "upload_large" ? jsonl(LARGE_BYTES, "large") : jsonl(SMALL_BYTES, "small");
  }
  return uploadBody;
}

function pick(list) {
  return list[(exec.vu.idInTest * 7919 + exec.vu.iterationInScenario) % list.length];
}

function runOp(seed) {
  switch (OP) {
    case "upload_small":
    case "upload_large":
      return upload(uploadContent(), `${OP}.jsonl`);
    case "file_retrieve":
      return http.get(`${BASE}/v1/files/${pick(seed.files)}`, { headers: headers(), tags: { name: OP } });
    case "file_list":
      return http.get(`${BASE}/v1/files?limit=${LIST_LIMIT}`, { headers: headers(), tags: { name: OP } });
    case "file_content":
      return http.get(`${BASE}/v1/files/${pick(seed.files)}/content`, { headers: headers(), tags: { name: OP } });
    case "batch_create":
      return createBatch(seed.inputFile);
    case "batch_retrieve":
      return http.get(`${BASE}/v1/batches/${pick(seed.batches)}`, { headers: headers(), tags: { name: OP } });
    case "batch_list":
      return http.get(`${BASE}/v1/batches?limit=${LIST_LIMIT}`, { headers: headers(), tags: { name: OP } });
    case "batch_cancel": {
      const created = createBatch(seed.inputFile);
      if (created.status !== 200 && created.status !== 201) {
        return created;
      }
      return http.post(`${BASE}/v1/batches/${created.json("id")}/cancel`, null, {
        headers: headers(),
        tags: { name: OP },
      });
    }
    default:
      throw new Error(`unknown OP ${OP}`);
  }
}

function record(res, started) {
  const ms = res.timings.duration;
  opDuration.add(ms);
  opStart.add(started);
  opEnd.add(Date.now());
  const counter = opStatus[res.status];
  if (counter) {
    counter.add(1);
  } else {
    opStatusOther.add(1);
  }
  const bucket = BUCKET_EDGES_MS.findIndex((edge) => ms <= edge);
  if (bucket === -1) {
    opBucketOverflow.add(1);
  } else {
    opBuckets[bucket].add(1);
  }
}

export default function (seed) {
  const measuring = exec.scenario.name === "measure";
  const started = Date.now();
  const res = runOp(seed);
  if (measuring) {
    record(res, started);
  }
}

export function handleSummary(data) {
  return {
    stdout: JSON.stringify({
      bucket_edges_ms: BUCKET_EDGES_MS,
      metrics: data.metrics,
      state: data.state,
    }),
  };
}
