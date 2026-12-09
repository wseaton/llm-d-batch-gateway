#!/usr/bin/env bash
set -euo pipefail

vllm-rs serve "$MODEL" \
    --data-parallel-size 1 --data-parallel-size-local 0 \
    --handshake-port 29550 \
    --host 0.0.0.0 --port 8000 \
    --served-model-name "$SERVED_MODEL_NAME" \
    --reasoning-parser none --tool-call-parser none &
frontend=$!

vllm-vcr play \
    --handshake-address tcp://127.0.0.1:29550 \
    --time-to-first-token "${MOCK_TTFT_MS:-0}" \
    --inter-token-latency "${MOCK_ITL_MS:-0}" \
    --replay-tokens /fixtures/vcr-dataset.jsonl \
    --replay-match prefix \
    --control-address 0.0.0.0:8001 \
    --log-requests &
engine=$!

trap 'kill "$engine" "$frontend" 2>/dev/null || true' TERM INT
wait -n "$frontend" "$engine"
kill "$engine" "$frontend" 2>/dev/null || true
wait || true
