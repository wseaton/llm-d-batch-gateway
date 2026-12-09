# batch-gateway (Rust)

Rust implementation of the OpenAI-compatible Batch (`/v1/batches`) and Files (`/v1/files`)
APIs. It runs standalone as the `batch-gateway` binary or embedded in praxis as filters.
Batch lines are dispatched through the llm-d-async protocol.

| Crate | Role |
|---|---|
| `batch-gateway-core` | Wire contracts, domain models, services, storage traits, byte stores |
| `batch-gateway-postgres` | Postgres catalogs and schema |
| `batch-gateway-config` | Configuration sections, secret overrides and service construction shared by the binary and the filters |
| `llm-d-async-producer` | llm-d-async producer over Redis and Postgres |
| `batch-gateway-worker` | Ingest, dispatch, result collection, finalize, cancel, expiry |
| `batch-gateway` | Binary with the `api`, `worker` and `gc` roles |
| `praxis-batch-filters` | `batch_gateway_files` and `batch_gateway_batches` praxis filters |

## Build and test

Run from this directory. The toolchain is pinned in `rust-toolchain.toml`. TLS and crypto
use the system OpenSSL.

```console
just build
just fmt
just lint
just test
just test-crate batch-gateway-core
just deny
```

Tests that need Postgres or Redis start them with testcontainers and a container engine.
