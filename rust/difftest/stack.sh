#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

go_obs_port="${DIFFTEST_GO_OBS_PORT:-18081}"
go_processor_port="${DIFFTEST_GO_PROCESSOR_PORT:-18090}"
rust_port="${DIFFTEST_RUST_PORT:-18180}"
rust_health_path="${DIFFTEST_RUST_HEALTH_PATH:-/health}"
rust_obs_port="${DIFFTEST_RUST_OBS_PORT:-18181}"
sealing_key="../target/difftest/sealing.key"
recordings="../target/difftest/vector"
health_timeout_secs="${DIFFTEST_HEALTH_TIMEOUT_SECS:-180}"

compose() {
    if docker compose version >/dev/null 2>&1; then
        docker compose "$@"
    else
        docker-compose "$@"
    fi
}

wait_for_http() {
    local name="$1" url="$2"
    local deadline=$((SECONDS + health_timeout_secs))
    until curl -sf -o /dev/null -m 2 "$url"; do
        if ((SECONDS >= deadline)); then
            echo "difftest: $name did not answer $url within ${health_timeout_secs}s" >&2
            return 1
        fi
        sleep 1
    done
    echo "difftest: $name ready at $url"
}

# Start every stack with an empty Vector recording. Vector is stopped first so
# it does not keep appending to files that were just deleted.
reset_recordings() {
    compose --profile metrics rm --stop --force vector >/dev/null 2>&1 || true
    rm -rf "$recordings"
    mkdir -p "$recordings"
}

make_sealing_key() {
    if [[ ! -s "$sealing_key" ]]; then
        mkdir -p "$(dirname "$sealing_key")"
        (umask 022 && openssl rand -hex 32 >"$sealing_key")
    fi
}

up() {
    local profiles=(--profile metrics)
    case "${1:-}" in
        rust)
            profiles+=(--profile rust)
            make_sealing_key
            ;;
        rust-sql)
            profiles+=(--profile rust --profile sql)
            export DIFFTEST_RUST_CONFIG=rust-gateway-sql.yaml
            make_sealing_key
            ;;
        rust-compat-go)
            profiles+=(--profile rust)
            export DIFFTEST_RUST_CONFIG=rust-gateway-compat-go.yaml
            make_sealing_key
            ;;
    esac
    reset_recordings
    compose ${profiles[@]+"${profiles[@]}"} build
    compose ${profiles[@]+"${profiles[@]}"} up -d --wait --wait-timeout "$health_timeout_secs"
    wait_for_http "go apiserver" "http://127.0.0.1:${go_obs_port}/ready"
    wait_for_http "go processor" "http://127.0.0.1:${go_processor_port}/ready"
    if [[ "${1:-}" == rust* ]]; then
        wait_for_http "rust gateway" "http://127.0.0.1:${rust_port}${rust_health_path}"
        wait_for_http "rust gateway readiness" "http://127.0.0.1:${rust_obs_port}/ready"
    fi
}

case "${1:-}" in
    up) up "${2:-}" ;;
    down) compose --profile rust --profile sql --profile metrics down --volumes --remove-orphans ;;
    logs) compose --profile rust --profile sql --profile metrics logs --follow --tail 200 "${2:?service name required}" ;;
    *)
        echo "usage: stack.sh up [rust | rust-sql | rust-compat-go] | down | logs <service>" >&2
        exit 2
        ;;
esac
