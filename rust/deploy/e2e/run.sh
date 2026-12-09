#!/usr/bin/env bash
# The real-hardware e2e of the Rust batch gateway. Every command that talks to
# a cluster takes the kube context and namespace explicitly and prints each
# kubectl, helm and buildit call before running it.
#
#   run.sh build    --context C --build-namespace N --tag T
#   run.sh deploy   --context C --namespace N --transport redis|sql --image REF [--pull-secret-from NS/NAME]
#   run.sh status   --context C --namespace N
#   run.sh test     --context C --namespace N [--local-port P] [--report PATH] [--lines N] [--skip-sdk]
#   run.sh teardown --context C --namespace N
#   run.sh delete-namespace --context C --namespace N
#
# build pushes the image and prints its digest-pinned ref on the last stdout
# line. teardown deletes vLLM first so the GPU is released, then everything
# else the e2e created; the namespace stays until delete-namespace.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rust_root="$(cd "$here/../.." && pwd)"
chart="$here/../chart/batch-gateway"
manifests="$here/manifests"
readonly release="batch-gateway"
readonly part_of="app.kubernetes.io/part-of=batch-gateway-e2e"

usage() {
    sed -n '2,15p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2
    exit 2
}

say() { printf '\n==> %s\n' "$*" >&2; }
run() {
    printf '+ %s\n' "$*" >&2
    "$@"
}

[[ $# -ge 1 ]] || usage
command="$1"
shift

context=""
namespace=""
build_namespace=""
tag=""
transport=""
image=""
pull_secret_from=""
local_port="18000"
report="$rust_root/target/e2e/report.json"
lines="300"
skip_sdk="false"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --context) context="${2:-}"; shift 2 ;;
        --namespace) namespace="${2:-}"; shift 2 ;;
        --build-namespace) build_namespace="${2:-}"; shift 2 ;;
        --tag) tag="${2:-}"; shift 2 ;;
        --transport) transport="${2:-}"; shift 2 ;;
        --image) image="${2:-}"; shift 2 ;;
        --pull-secret-from) pull_secret_from="${2:-}"; shift 2 ;;
        --local-port) local_port="${2:-}"; shift 2 ;;
        --report) report="${2:-}"; shift 2 ;;
        --lines) lines="${2:-}"; shift 2 ;;
        --skip-sdk) skip_sdk="true"; shift ;;
        *) usage ;;
    esac
done

require() {
    local name
    for name in "$@"; do
        if [[ -z "${!name}" ]]; then
            echo "$command needs --${name//_/-}" >&2
            exit 2
        fi
    done
}

kc() { run kubectl --context "$context" --namespace "$namespace" "$@"; }

# The Helm --set flags that select image reference $1 (repo@sha256:..., repo:tag@sha256:... or repo:tag).
image_flags() {
    local ref="$1" repository digest="" tag_part=""
    if [[ "$ref" == *@* ]]; then
        repository="${ref%@*}"
        digest="${ref#*@}"
    else
        repository="$ref"
    fi
    if [[ "${repository##*/}" == *:* ]]; then
        tag_part="${repository##*:}"
        repository="${repository%:*}"
    fi
    printf '%s\n' --set-string "image.repository=$repository"
    if [[ -n "$digest" ]]; then
        printf '%s\n' --set-string "image.digest=$digest"
    elif [[ -n "$tag_part" ]]; then
        printf '%s\n' --set-string "image.tag=$tag_part"
    else
        echo "--image $ref has neither a tag nor a digest" >&2
        exit 2
    fi
}

cmd_build() {
    require context build_namespace tag
    say "build quay.io/wseaton/batch-gateway-rs:$tag on $context in namespace $build_namespace and push it"
    cd "$rust_root"
    run buildit build "quay.io/wseaton/batch-gateway-rs:$tag" \
        --kubecontext "$context" -n "$build_namespace" \
        -f difftest/Containerfile.rust -c .
}

cmd_deploy() {
    require context namespace transport image
    case "$transport" in
        redis | sql) ;;
        *) echo "--transport must be redis or sql" >&2; exit 2 ;;
    esac
    local flags
    flags="$(image_flags "$image")"

    if run kubectl --context "$context" get namespace "$namespace" >/dev/null 2>&1; then
        say "namespace $namespace exists in $context"
    else
        say "create namespace $namespace in $context"
        run kubectl --context "$context" create namespace "$namespace"
        run kubectl --context "$context" label namespace "$namespace" "$part_of"
    fi

    say "create missing secrets in $namespace"
    local secret_args=(--context "$context" --namespace "$namespace")
    if [[ -n "$pull_secret_from" ]]; then
        secret_args+=(--pull-secret-from "$pull_secret_from")
    fi
    run "$here/secrets.sh" "${secret_args[@]}"

    say "apply postgres, seaweedfs and vllm in $namespace"
    kc apply -f "$manifests/postgres.yaml" -f "$manifests/seaweedfs.yaml" -f "$manifests/vllm.yaml"
    if [[ "$transport" == "redis" ]]; then
        say "apply redis in $namespace"
        kc apply -f "$manifests/redis.yaml"
    fi

    say "wait for postgres and seaweedfs"
    kc rollout status deployment/postgres --timeout=5m
    kc rollout status deployment/seaweedfs --timeout=5m
    if [[ "$transport" == "redis" ]]; then
        kc rollout status deployment/redis --timeout=5m
    fi

    say "create the bucket in $namespace"
    kc delete job seaweedfs-bucket --ignore-not-found
    kc apply -f "$manifests/seaweedfs-bucket.yaml"
    kc wait --for=condition=complete job/seaweedfs-bucket --timeout=5m

    say "wait for vllm (model download and load)"
    kc rollout status deployment/vllm --timeout=45m

    say "apply llm-d-async ($transport transport) in $namespace"
    kc apply -f "$manifests/llm-d-async-$transport.yaml"
    kc rollout status deployment/llm-d-async --timeout=5m

    say "install the gateway release $release in $namespace"
    # shellcheck disable=SC2086
    run helm upgrade --install "$release" "$chart" \
        --kube-context "$context" --namespace "$namespace" \
        -f "$here/gateway/values-common.yaml" -f "$here/gateway/values-$transport.yaml" \
        $flags --wait --timeout 10m
    kc get pods -o wide
}

cmd_status() {
    require context namespace
    kc get deployments,pods,services,jobs -o wide
    run helm status "$release" --kube-context "$context" --namespace "$namespace" || true
}

cmd_test() {
    require context namespace
    local base_url="http://127.0.0.1:$local_port"
    kc get service "$release-api" >/dev/null

    say "port-forward service $release-api to $base_url"
    printf '+ kubectl --context %s --namespace %s port-forward service/%s %s:8000\n' \
        "$context" "$namespace" "$release-api" "$local_port" >&2
    kubectl --context "$context" --namespace "$namespace" \
        port-forward "service/$release-api" "$local_port:8000" >/dev/null &
    forward_pid=$!
    trap 'kill "$forward_pid" 2>/dev/null || true' EXIT
    local attempt
    for attempt in $(seq 1 30); do
        if curl -s -o /dev/null "$base_url/health"; then
            break
        fi
        if [[ "$attempt" == 30 ]]; then
            echo "port-forward to $base_url did not come up" >&2
            exit 1
        fi
        sleep 1
    done

    local failed=0
    mkdir -p "$(dirname "$report")"
    say "acceptance test against $base_url, report $report"
    (cd "$here/acceptance" && run uv run python acceptance.py \
        --base-url "$base_url" --report "$report" --lines "$lines") || failed=1

    if [[ "$skip_sdk" != "true" ]]; then
        say "difftest SDK suite against $base_url"
        (cd "$rust_root/difftest/sdk" && \
            DIFFTEST_SDK_TARGETS="rust=$base_url" DIFFTEST_SDK_TENANT_HEADER=x-tenant-id \
            run uv run pytest -k "not test_batch_runs_to_completion") || failed=1
    fi
    return "$failed"
}

cmd_teardown() {
    require context namespace
    say "delete vllm in $namespace first to release the GPU"
    kc delete deployment vllm --ignore-not-found --cascade=foreground --wait=true
    say "uninstall the gateway release $release from $namespace"
    run helm uninstall "$release" --kube-context "$context" --namespace "$namespace" --wait --ignore-not-found
    say "delete the remaining e2e resources in $namespace"
    kc delete deployment,service,configmap,job,serviceaccount,secret -l "$part_of" --ignore-not-found --wait=true
}

cmd_delete_namespace() {
    require context namespace
    local label
    label="$(run kubectl --context "$context" get namespace "$namespace" \
        -o jsonpath='{.metadata.labels.app\.kubernetes\.io/part-of}')"
    if [[ "$label" != "batch-gateway-e2e" ]]; then
        echo "namespace $namespace was not created by run.sh deploy (no $part_of label); not deleting it" >&2
        exit 1
    fi
    say "delete namespace $namespace in $context"
    run kubectl --context "$context" delete namespace "$namespace" --wait=true
}

case "$command" in
    build) cmd_build ;;
    deploy) cmd_deploy ;;
    status) cmd_status ;;
    test) cmd_test ;;
    teardown) cmd_teardown ;;
    delete-namespace) cmd_delete_namespace ;;
    *) usage ;;
esac
