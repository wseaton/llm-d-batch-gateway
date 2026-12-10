#!/usr/bin/env bash
# Go vs Rust batch gateway benchmark.
#
# Local (compose project difftest-bench, ports 28xxx, nothing is built):
#   run.sh size|startup|api|batch|all [--quick] [--out DIR] [--rust-log LEVEL] [--keep-stack] [--reuse-stack]
#       [--ops OP,...] [--concurrency N,...] [--warmup S] [--duration S] [--reps N]
#
# Cluster (every kubectl and helm call that changes the cluster is printed first):
#   run.sh deploy --target k8s --context C --namespace N --rust-image REF [--gateway-node NODE] [--loadgen-node NODE]
#   run.sh size|startup|api|batch|all|real-model --target k8s --context C --namespace N [--quick] [--out DIR]
#       [--gateway-node NODE] [--loadgen-node NODE] [--real-model-lines N] [--real-model-runs N] [--real-model-max-tokens N]
#   run.sh teardown --target k8s --context C --namespace N
#   Add --dry-run (with --rust-image) to render every manifest and validate it with
#   kubectl apply --dry-run=client; nothing in the cluster changes.
#
#   run.sh report RESULTS_JSON [--cluster K8S_RESULTS_JSON] [--html PATH] [--md PATH]
#
# Output goes to rust/target/bench/<UTC timestamp>/ (cluster: k8s-<UTC timestamp>/):
# results.json, raw/, report.html and report.md.
set -euo pipefail

script="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
bench_dir="$(dirname "$script")"

bench_python() {
    PYTHONPATH="$bench_dir" uv run --quiet --project "$bench_dir" python -m "$@"
}

usage() {
    sed -n '2,19p' "$script" | sed 's/^# \{0,1\}//' >&2
    exit 2
}

require() {
    local tool
    for tool in "$@"; do
        if ! command -v "$tool" >/dev/null 2>&1; then
            echo "bench: $tool is required" >&2
            exit 2
        fi
    done
}

[[ $# -ge 1 ]] || usage
phase="$1"
shift

case "$phase" in
    size | startup | api | batch | all | deploy | teardown | real-model)
        args=("$phase")
        target="local"
        dry_run="false"
        while [[ $# -gt 0 ]]; do
            case "$1" in
                --target)
                    target="${2:?--target needs a value}"
                    args+=("$1" "$2")
                    shift 2
                    ;;
                --out | --rust-log | --context | --namespace | --rust-image | --gateway-node | --loadgen-node | \
                    --real-model-lines | --real-model-runs | --real-model-max-tokens | \
                    --ops | --concurrency | --warmup | --duration | --reps)
                    args+=("$1" "${2:?$1 needs a value}")
                    shift 2
                    ;;
                --dry-run)
                    dry_run="true"
                    args+=("$1")
                    shift
                    ;;
                --quick | --keep-stack | --reuse-stack)
                    args+=("$1")
                    shift
                    ;;
                *) usage ;;
            esac
        done
        case "$target" in
            k8s)
                require uv kubectl helm git
                if [[ "$dry_run" == "true" || "$phase" == "deploy" || "$phase" == "teardown" ]]; then
                    bench_python gwbench "${args[@]}"
                    exit $?
                fi
                ;;
            local)
                if [[ "$dry_run" == "true" ]]; then
                    echo "bench: --dry-run needs --target k8s" >&2
                    exit 2
                fi
                require uv docker docker-compose file
                if ! docker info >/dev/null 2>&1; then
                    echo "bench: the container runtime is not reachable" >&2
                    exit 2
                fi
                ;;
            *) usage ;;
        esac
        status=0
        results="$(bench_python gwbench "${args[@]}")" || status=$?
        if [[ -n "$results" && -s "$results" ]]; then
            bench_python report "$results" || echo "bench: report not written; measurements are in $results, render with run.sh report" >&2
        fi
        exit "$status"
        ;;
    report)
        require uv
        [[ $# -ge 1 ]] || usage
        bench_python report "$@"
        ;;
    *) usage ;;
esac
