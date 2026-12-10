## What the evidence supports

The cluster numbers below come from the Rust image built at commit `751c33e2`. Later commits change the upload path, state ownership, dispatch order and tracing, and are not in these measurements.

- **Smaller to ship.** Pulling every role is {{cluster.size.registry.rust.pull_bytes_all_roles}} for Rust against {{cluster.size.registry.go.pull_bytes_all_roles}} for Go ({{ratio(cluster.size.registry.go.pull_bytes_all_roles, cluster.size.registry.rust.pull_bytes_all_roles)}}). Rust is one image for three roles; Go is three images.
- **Ready sooner.** Cold start to the first ready response is {{cluster.startup.results.rust.cold.ready_ms}} for Rust and {{cluster.startup.results.go.cold.ready_ms}} for Go. See [cluster startup](#cluster-startup).
- **Less memory.** An idle API pod holds {{cluster.api.idle_memory.rust.roles.api}} in Rust and {{cluster.api.idle_memory.go.roles.api}} in Go. During large uploads the Rust API pods held less than half of what the Go pods did.
- **Faster batches when the gateway is the limit.** Against the replay model server, a 10,000 line batch runs at {{cluster.batch.summary[side=rust,lines=10000].lines_per_s}} lines per second in Rust and {{cluster.batch.summary[side=go,lines=10000].lines_per_s}} in Go. At 100 lines the two are equal.
- **No difference when inference is the limit.** On Qwen2.5-32B, 200 lines took {{cluster.real_model.summary[side=rust,lines=200].wall_s}} in Rust and {{cluster.real_model.summary[side=go,lines=200].wall_s}} in Go. The gateway is not where the time goes.
- **API throughput is mixed.** Rust is ahead on lists and on tail latency under load: batch create at concurrency 128 has a p99 of {{cluster.api.summary[side=rust,op=batch_create,concurrency=128].latency_ms.p99}} against {{cluster.api.summary[side=go,op=batch_create,concurrency=128].latency_ms.p99}}. Go is ahead on single-object reads ({{cluster.api.summary[side=go,op=file_retrieve,concurrency=32].throughput_rps}} against {{cluster.api.summary[side=rust,op=file_retrieve,concurrency=32].throughput_rps}} requests per second for file retrieve at concurrency 32) and on every read at concurrency 1.
- **Behaviour matches where it is compared.** The differential suite runs the same scenarios against both gateways and compares HTTP transcripts, output files and metrics: 13 scenarios pass with no failures and no stale exceptions, on both transports. Every accepted difference has a written reason.
- **It runs on real hardware.** The acceptance test passed on both the Redis and the SQL transport with a 32B model on two GPUs.

## What was not measured or verified

- **Two Rust results in this run are defects, not characteristics.** Small uploads plateau at about {{cluster.api.summary[side=rust,op=upload_small,concurrency=32].throughput_rps}} requests per second whatever the concurrency, because every upload from one tenant queued on a quota lock; a later commit shortens that critical section and has not been re-measured on the cluster. File download shows a flat p99 near {{cluster.api.summary[side=rust,op=file_content,concurrency=1].latency_ms.p99}} at every concurrency with almost no CPU use, which points at a missing TCP no-delay setting on accepted connections; the fix is in progress.
- **The benchmark shares its nodes.** Other tenants requested CPU and GPUs on the gateway node during the run. Their requests are recorded per phase; their actual use is not.
- **The local numbers are a quick run** on a laptop virtual machine: one repetition and short windows. Use them for size only.
- **The gateway path through the endpoint picker has not been run on a cluster yet.** Trace propagation, flow control, fairness and priority are implemented and tested locally; the cluster acceptance scenarios for them are pending.
- **Not verified:** S3 and GCS under the embedded filters, real GCS, Redis Sentinel and Cluster, a worker alongside the embedded filters. See the known gaps document.

## Costs and constraints

- **One coordination store.** Postgres holds leases, the per-line ledger and quotas. There is no Redis for gateway state, and no synchronous dispatch path: every line goes through llm-d-async.
- **Deliberate differences from Go** are listed in the known gaps document: a default per-tenant quota, different error-file codes, per-line reporting of invalid input, and near-instant claims through Postgres notifications, which change what a cancel sent right after create returns.
- **Schema upgrades are in place and one way.** The file, batch and worker schemas each moved forward during this work, upgraded under an advisory lock at startup.
- **Embedded in praxis, uploads are buffered in memory**, and a filter without a path condition makes praxis buffer every request on the chain.
- **Upstream work is proposed, not merged:** result notifications and unconditional trace propagation in llm-d-async, and per-metric histogram buckets in praxis.
