#!/usr/bin/env bash
# Build a praxis-ai server binary that links praxis-batch-filters, and run the
# embedded end-to-end test against it.
#
#   praxis-ai.sh build   copy a praxis-ai checkout, add this crate, build praxis-ai
#   praxis-ai.sh test    build, then run tests/praxis_e2e.rs against the binary
#   praxis-ai.sh serve   build, then serve on PRAXIS_E2E_PORT over a Postgres container migrated by
#                        `batch-gateway migrate`, for difftest; one warm-up request starts the
#                        services so /metrics is not empty
#   praxis-ai.sh clean   delete PRAXIS_AI_WORK
#
# Environment:
#   PRAXIS_AI_SRC      praxis-ai checkout to copy; cloned at PRAXIS_AI_REV when unset
#   PRAXIS_AI_REV      praxis-ai revision to clone (default below)
#   PRAXIS_AI_WORK     writable work directory (default rust/target/praxis-ai)
#   PRAXIS_E2E_PORT    listener port of `serve` (default 18280; admin on the next port)
#   PRAXIS_E2E_ADMIN_HOST
#                      address `serve` binds the admin listener (/metrics) to (default
#                      0.0.0.0, so the difftest Vector container can scrape it; praxis
#                      answers a loopback-bound admin listener only for a loopback Host).
#                      For local testing only: set 127.0.0.1 on a shared network.
#   PRAXIS_E2E_PG_PORT host port of the `serve` Postgres container (default 15433)
set -euo pipefail

crate_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
rust_dir="$(cd "$crate_dir/../.." && pwd)"
work="${PRAXIS_AI_WORK:-$rust_dir/target/praxis-ai}"
src="$work/src"
praxis_ai_rev="${PRAXIS_AI_REV:-2fe772e}"

praxis_rev() {
    perl -ne 'print $1 if /^praxis-filter = .*rev = "([0-9a-f]+)"/' "$rust_dir/Cargo.toml"
}

prepare() {
    mkdir -p "$work"
    if [[ -n "${PRAXIS_AI_SRC:-}" ]]; then
        rsync -a --delete --exclude .git --exclude target "$PRAXIS_AI_SRC/" "$src/"
    elif [[ ! -d "$src/.git" ]]; then
        rm -rf "$src"
        git clone --quiet https://github.com/praxis-proxy/ai "$src"
        git -C "$src" checkout --quiet "$praxis_ai_rev"
    fi
    local rev
    rev="$(praxis_rev)"
    if [[ -z "$rev" ]]; then
        echo "no praxis-filter rev in $rust_dir/Cargo.toml" >&2
        exit 1
    fi
    perl -pi -e 's{(git = "https://github.com/praxis-proxy/praxis"), (?:branch = "[^"]*"|rev = "[0-9a-f]+")}{$1, rev = "'"$rev"'"}g' "$src/Cargo.toml"
    if ! grep -q '^praxis-batch-filters = ' "$src/server/Cargo.toml"; then
        perl -pi -e 's{^\[dependencies\]$}{[dependencies]\npraxis-batch-filters = { path = "'"$crate_dir"'" }}' "$src/server/Cargo.toml"
    fi
}

build() {
    prepare
    local started=$SECONDS
    (
        cd "$src"
        CARGO_TARGET_DIR="$work/target" CARGO_BUILD_BUILD_DIR="$work/build" CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 \
            cargo build -p praxis-ai-proxy --bin praxis-ai
    )
    echo "praxis-ai built in $((SECONDS - started))s: $work/target/debug/praxis-ai"
}

serve_entry() {
    local filter=$1 prefix=$2 pg_port=$3
    cat <<EOF
      - filter: $filter
        conditions:
          - when:
              path_prefix: "$prefix"
        tenancy:
          header: X-MaaS-Username
          default_tenant: default
        postgres:
          url: "postgres://postgres:postgres@127.0.0.1:$pg_port/postgres"
          ssl_mode: disable
        store:
          filesystem:
            root: "$work/serve-store"
        files:
          max_file_bytes: 1048576
          default_expires_after: 86400
        sealing:
          enabled: false
EOF
}

migrate_config() {
    local pg_port=$1
    cat <<EOF
roles: [gc]
postgres:
  url: "postgres://postgres:postgres@127.0.0.1:$pg_port/postgres"
  ssl_mode: disable
store:
  filesystem:
    root: "$work/serve-store"
EOF
}

serve_config() {
    local port=$1 pg_port=$2 admin_host=$3
    cat <<EOF
admin:
  metrics_address: "$admin_host:$((port + 1))"
listeners:
  - name: api
    address: "127.0.0.1:$port"
    filter_chains:
      - main
filter_chains:
  - name: main
    filters:
      - filter: request_id
EOF
    serve_entry batch_gateway_files /v1/files "$pg_port"
    serve_entry batch_gateway_batches /v1/batches "$pg_port"
    cat <<EOF
      - filter: static_response
        status: 404
        headers:
          - name: Content-Type
            value: application/json
        body: '{"error": "not found"}'
EOF
}

serve() {
    build
    local port="${PRAXIS_E2E_PORT:-18280}"
    local pg_port="${PRAXIS_E2E_PG_PORT:-15433}"
    local admin_host="${PRAXIS_E2E_ADMIN_HOST:-0.0.0.0}"
    local pg=praxis-batch-filters-serve-pg
    docker rm -f "$pg" >/dev/null 2>&1 || true
    rm -rf "$work/serve-store"
    docker run -d --rm --name "$pg" -e POSTGRES_PASSWORD=postgres \
        -p "127.0.0.1:$pg_port:5432" postgres:17-alpine >/dev/null
    trap 'docker rm -f praxis-batch-filters-serve-pg >/dev/null 2>&1 || true' EXIT
    until docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; do
        sleep 0.5
    done
    migrate_config "$pg_port" >"$work/migrate.yaml"
    (cd "$rust_dir" && cargo run --quiet -p batch-gateway -- --config "$work/migrate.yaml" migrate)
    serve_config "$port" "$pg_port" "$admin_host" >"$work/serve.yaml"
    "$work/target/debug/praxis-ai" -c "$work/serve.yaml" &
    local praxis=$!
    trap 'kill '"$praxis"' 2>/dev/null; docker rm -f praxis-batch-filters-serve-pg >/dev/null 2>&1 || true' EXIT
    until curl -sf -o /dev/null -H 'X-MaaS-Username: praxis-serve-warmup' "http://127.0.0.1:$port/v1/files"; do
        kill -0 "$praxis" 2>/dev/null || exit 1
        sleep 0.5
    done
    echo "praxis-ai serving on http://127.0.0.1:$port, metrics on http://$admin_host:$((port + 1))/metrics (config $work/serve.yaml)"
    wait "$praxis"
}

case "${1:-}" in
    build)
        build
        ;;
    test)
        build
        cd "$rust_dir"
        PRAXIS_AI_BIN="$work/target/debug/praxis-ai" \
            cargo nextest run -p praxis-batch-filters --features praxis-e2e --test praxis_e2e
        ;;
    serve)
        serve
        ;;
    clean)
        rm -rf "$work"
        ;;
    *)
        echo "usage: $0 build|test|serve|clean" >&2
        exit 2
        ;;
esac
