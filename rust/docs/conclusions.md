## What the evidence supports

- **Smaller and quicker to start.** {{cluster.size.registry.rust.pull_bytes_all_roles}} to pull against {{cluster.size.registry.go.pull_bytes_all_roles}}; ready in {{cluster.startup.results.rust.cold.ready_ms}} against {{cluster.startup.results.go.cold.ready_ms}}.
- **Faster batches when the gateway is the limit.** {{cluster.batch.summary[side=rust,lines=1000].lines_per_s}} lines per second against {{cluster.batch.summary[side=go,lines=1000].lines_per_s}} at 1,000 lines. Rust wakes on a Postgres notification; Go polls.
- **Equal when inference is the limit.** 200 lines on a 32B model: {{cluster.real_model.summary[side=rust,lines=200].wall_s}} against {{cluster.real_model.summary[side=go,lines=200].wall_s}}.
- **Faster API under load.** At concurrency 128, batch create runs at {{cluster.api.summary[side=rust,op=batch_create,concurrency=128].throughput_rps}} requests per second against {{cluster.api.summary[side=go,op=batch_create,concurrency=128].throughput_rps}}, and small uploads at {{cluster.api.summary[side=rust,op=upload_small,concurrency=128].throughput_rps}} against {{cluster.api.summary[side=go,op=upload_small,concurrency=128].throughput_rps}} with the tenant quota still a hard limit. Every measured operation is ahead of Go at concurrency 32 and 128.
- **Same behaviour where compared.** 13 differential scenarios pass with no stale exceptions.
- **Runs on real hardware.** Direct and through the endpoint picker with flow control, on Redis and SQL, with one trace from client to model server.

## What was not measured or verified

- **Small uploads at low concurrency** are behind Go: {{cluster.api.summary[side=rust,op=upload_small,concurrency=8].throughput_rps}} against {{cluster.api.summary[side=go,op=upload_small,concurrency=8].throughput_rps}} requests per second at concurrency 8.
- **What each extra feature costs** was not separated. With all of them off (`compat: go`), batch create reaches {{cluster.api.summary[side=rust_go,op=batch_create,concurrency=128].throughput_rps}}.
- **Batch timings vary widely** between repetitions on the shared cluster.
- **The cluster is shared.** Other tenants ran on the same nodes.
- **Real-model numbers** come from an earlier image and were not repeated.
- **One cluster, one model** for the endpoint picker scenarios.
- **Not verified:** real GCS, S3 under praxis, Redis Sentinel and Cluster.

## Costs and constraints

- **Postgres is the only coordination store**, and dispatch is async only.
- **Migrations are an explicit step**, with no down migrations.
- **`compat: go`** turns off the features Go lacks: quota, notifications, trace headers, fairness header.
- **Three things are always on** for crash safety: delayed file deletion, the per-line ledger, two-phase upload.
- **Under praxis, uploads are buffered in memory.**
- **Upstream changes are proposed, not merged.**
