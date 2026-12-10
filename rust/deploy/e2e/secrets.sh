#!/usr/bin/env bash
# Create the e2e Secrets in a namespace from random values. A Secret that
# already exists is kept, so passwords stay in step with running databases.
#
#   secrets.sh --context CONTEXT --namespace NAMESPACE [--pull-secret-from NS/NAME]
#
# --pull-secret-from copies an image pull Secret from another namespace.
set -euo pipefail

usage() {
    echo "usage: $0 --context CONTEXT --namespace NAMESPACE [--pull-secret-from NS/NAME]" >&2
    exit 2
}

context=""
namespace=""
pull_secret_from=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --context) context="${2:-}"; shift 2 ;;
        --namespace) namespace="${2:-}"; shift 2 ;;
        --pull-secret-from) pull_secret_from="${2:-}"; shift 2 ;;
        *) usage ;;
    esac
done
[[ -n "$context" && -n "$namespace" ]] || usage

readonly part_of="app.kubernetes.io/part-of=batch-gateway-e2e"
readonly s3_access_key_id="batch-gateway"

say() { printf '==> %s\n' "$*" >&2; }
kc() { kubectl --context "$context" --namespace "$namespace" "$@"; }
exists() { kc get secret "$1" >/dev/null 2>&1; }

if ! kubectl --context "$context" get namespace "$namespace" >/dev/null 2>&1; then
    echo "namespace $namespace does not exist in context $context" >&2
    exit 1
fi

umask 077
workdir="$(mktemp -d)"
trap 'rm -rf "$workdir"' EXIT

# Write a random hex value of $2 bytes to the file $1.
random_hex() { openssl rand -hex "$2" | tr -d '\n' >"$1"; }

# Create Secret $1 from the files in directory $2, one key per file.
create() {
    local name="$1" dir="$2"
    if exists "$name"; then
        say "keep existing secret $name in $namespace (context $context)"
        return
    fi
    say "create secret $name in $namespace (context $context)"
    kc create secret generic "$name" --from-file="$dir" >/dev/null
    kc label secret "$name" "$part_of" >/dev/null
}

postgres="$workdir/e2e-postgres"
mkdir "$postgres"
random_hex "$postgres/superuser-password" 24
random_hex "$postgres/gateway-password" 24
random_hex "$postgres/async-password" 24
printf 'postgres://batch_gateway:%s@postgres:5432/batch_gateway?sslmode=disable' \
    "$(cat "$postgres/gateway-password")" >"$postgres/gateway-url"
printf 'postgres://llm_d_async:%s@postgres:5432/llm_d_async?sslmode=disable' \
    "$(cat "$postgres/async-password")" >"$postgres/async-url"
create e2e-postgres "$postgres"

redis="$workdir/e2e-redis"
mkdir "$redis"
random_hex "$redis/password" 24
printf 'redis://:%s@redis:6379/0' "$(cat "$redis/password")" >"$redis/url"
create e2e-redis "$redis"

s3="$workdir/e2e-s3"
mkdir "$s3"
printf '%s' "$s3_access_key_id" >"$s3/access-key-id"
random_hex "$s3/secret-access-key" 32
jq -n --arg key "$s3_access_key_id" --rawfile secret "$s3/secret-access-key" '{
    identities: [{
        name: "batch-gateway",
        credentials: [{accessKey: $key, secretKey: $secret}],
        actions: ["Admin", "Read", "Write", "List", "Tagging"]
    }]
}' >"$s3/s3.json"
create e2e-s3 "$s3"

sealing="$workdir/e2e-sealing"
mkdir "$sealing"
random_hex "$sealing/k1.key" 32
create e2e-sealing "$sealing"

proxy_token="$workdir/e2e-proxy-token"
mkdir "$proxy_token"
random_hex "$proxy_token/token" 32
create e2e-proxy-token "$proxy_token"

if [[ -n "$pull_secret_from" ]]; then
    source_namespace="${pull_secret_from%%/*}"
    source_name="${pull_secret_from#*/}"
    [[ "$source_namespace" != "$pull_secret_from" && -n "$source_name" ]] || usage
    if exists "$source_name"; then
        say "keep existing secret $source_name in $namespace (context $context)"
    else
        say "copy secret $source_name from $source_namespace into $namespace (context $context)"
        kubectl --context "$context" --namespace "$source_namespace" get secret "$source_name" -o json \
            | jq --arg name "$source_name" '{
                apiVersion, kind, type, data,
                metadata: {name: $name, labels: {"app.kubernetes.io/part-of": "batch-gateway-e2e"}}
            }' \
            | kc apply -f - >/dev/null
    fi
fi
