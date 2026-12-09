# difftest

Runs the Go gateway and the Rust gateway side by side and diffs their HTTP behavior.

```sh
just diff-up-rust   # build and start both gateways plus their dependencies
just difftest       # run every scenario, Go on the left, Rust on the right
```

Exit status: 0 when every scenario matches, 1 on any difference outside the allowlist or a
scenario error, 2 for bad arguments. The text report goes to stdout; the full JSON report with
raw and normalized transcripts goes to `rust/target/difftest/report.json`.

## Recipes (run from `rust/`)

- `just diff-up`: Postgres, Redis, SeaweedFS (S3), vllm-vcr replaying `fixtures/vcr-dataset.jsonl`,
  the llm-d-async worker and the Go apiserver, processor and gc. Go listens on `127.0.0.1:18080`.
- `just diff-up-rust`: the same plus the `rust-gateway` service on `127.0.0.1:18180`.
- `just diff-down`: stop everything and delete the volumes.
- `just difftest *args`: run the diff. `--list` shows scenarios, `-s NAME` picks some.
- `just difftest-self`: Go against Go with an empty allowlist. It must pass; if it does not, the
  harness is wrong, not the gateway.
- `just difftest-sdk *args`: the official `openai` Python client against both gateways (uv, pytest).
  Unreachable gateways are skipped.
- `just diff-logs SERVICE`: follow one service's logs.

## Pointing at gateways that are already running

`just difftest --left URL --right URL` (or `DIFFTEST_LEFT` / `DIFFTEST_RIGHT`). Each side has
`--*-tenant-header` and `--*-tenant-prefix`; every scenario attempt uses fresh tenants, so a
shared database is fine. The SDK suite reads `DIFFTEST_SDK_TARGETS=go=URL,rust=URL`.

## Adding a scenario

Implement `Scenario` in `src/scenario/` and add it to `scenario::all()`. Use `SideCtx::send` with
`Call::...record("step")` for exchanges to compare, and `SideCtx::observe` for derived facts.
Mark arrays whose order is not part of the contract with `.unordered(pointer)` and values that
legitimately vary with `.masked(pointer)`. Return `ScenarioError::Precondition` when timing
prevented the setup; the runner retries with fresh tenants (`--attempts`).

Normalization: ids become `<file:N>`, `<batch:N>` and so on by first appearance (shapes are
compared in the synthetic `id-shapes` step), timestamps become `<ts>` with ordering checks,
`expires_at` becomes `created_at+Ns`, JSON key order and whitespace are ignored.

## Allowlist

`allowlist.json` lists intended differences. Each entry has `scenario` and `step` (a name or
`*`), `path` (a JSON pointer into `{status, headers, body}`; `*` matches one segment, a final `**`
matches the rest), optional `kind`, optional exact `left` / `right` values, and a one-sentence
`reason`. Entries that cover nothing in a scenario that ran are reported as stale; delete them.
