# batch-gateway (Rust)

Rust implementation of the OpenAI-compatible Batch (`/v1/batches`) and Files (`/v1/files`)
APIs. It runs standalone as the `batch-gateway` binary, or with the HTTP API embedded in
praxis-ai as filters. Every batch line is dispatched through llm-d-async over Redis or Postgres;
the gateway never calls an inference server itself. Postgres holds all metadata and
coordination state, and an S3, GCS or local filesystem store holds file bytes.

| Crate | Role |
|---|---|
| `batch-gateway-core` | Wire contracts, domain models, services, the transport-neutral HTTP API, storage traits, byte stores, header sealing |
| `batch-gateway-postgres` | Postgres catalogs, request ledger, batch ownership, schema and migrations |
| `batch-gateway-config` | Configuration sections, secret overrides and service construction shared by the binary and the filters |
| `llm-d-async-producer` | llm-d-async producer over Redis sorted sets and Postgres |
| `batch-gateway-worker` | Ingest, dispatch, result collection, finalize, cancel, expiry, and the worker gc sweeps |
| `batch-gateway` | Binary with the `api`, `worker` and `gc` roles |
| `praxis-batch-filters` | `batch_gateway_files` and `batch_gateway_batches` praxis filters |
| `difftest` | Harness that diffs the Go and Rust gateways |

## Quick start

Standalone, against Postgres 13 or newer, a byte store, and an llm-d-async v1.1.0 processor with
its Redis (see [operations](docs/operations.md#llm-d-async)):

```sh
cargo build --release -p batch-gateway
openssl rand -hex 32 > k1.key && chmod 600 k1.key
cp crates/batch-gateway/config.example.yaml config.yaml
# edit config.yaml: postgres.ssl_mode, store, worker.routing, worker.transport, sealing key file
export BATCH_GATEWAY_POSTGRES_URL=postgres://batch:secret@127.0.0.1:5432/batch
export BATCH_GATEWAY_PROXY_TOKEN=change-me
target/release/batch-gateway --config config.yaml --check
target/release/batch-gateway --config config.yaml
curl -H 'X-MaaS-Username: acme' -H 'X-Gateway-Token: change-me' http://127.0.0.1:8000/v1/batches
```

The difftest stack builds the images and runs the Go gateway and the Rust gateway side by side,
with Postgres, Redis, SeaweedFS, llm-d-async and a replaying inference server:

```sh
just diff-up-rust        # Rust gateway on 127.0.0.1:18180, Go on 127.0.0.1:18080
just difftest            # diff every scenario, transcripts and metrics
just difftest-sdk        # the OpenAI Python SDK against both
just diff-down
```

`just diff-up-rust-sql` runs the Rust gateway on the llm-d-async SQL transport instead.

## Build and test

Run from this directory. The toolchain is pinned in `rust-toolchain.toml`. TLS and crypto use
the system OpenSSL.

```console
just build
just fmt
just lint
just test
just test-crate batch-gateway-core
just deny
```

Tests that need Postgres, Redis, SeaweedFS or llm-d-async start them with testcontainers and a
container engine. `just --list` shows every recipe.

## Documentation

- [Architecture](docs/architecture.md): components, crates, how a batch flows, states, crash
  behaviour, sealing.
- [Operations](docs/operations.md): configuration, secrets, keys, scaling, monitoring, gc,
  dependencies, upgrades, praxis.
- [Known gaps](docs/known-gaps.md): what is not supported, not verified, or different from Go.
- [Upstream proposals](docs/upstream-proposals.md): changes worth proposing to llm-d-async and
  praxis.
- [Metrics](docs/metrics.md): every family and how it maps to the Go gateway.
- [Conclusions](docs/conclusions.md): what the test and benchmark evidence supports.
- [Configuration reference](crates/batch-gateway/config.example.yaml): every key with its
  default.
- [Deployment](deploy/README.md): Helm chart, secrets, end-to-end run on a GPU cluster.
- [praxis filters](crates/praxis-batch-filters/README.md): building praxis-ai with the filters,
  their configuration and differences.
- [difftest](difftest/README.md) and [bench](difftest/bench/README.md): the differential test
  and the benchmark.
