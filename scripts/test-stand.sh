#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

mode=${1:-native}
if [[ "$mode" != native && "$mode" != compose ]]; then
    printf 'Usage: %s [native|compose]\n' "$0" >&2
    exit 2
fi

tmp=$(mktemp -d)
pids=()
project="llm-gateway-check-$$"
cleanup() {
    if [[ "$mode" == compose ]]; then
        docker compose -p "$project" down --remove-orphans >/dev/null 2>&1 || true
    else
        for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
        for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
    fi
    rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

export GATEWAY_TOKEN
GATEWAY_TOKEN=$(openssl rand -hex 24)
export GATEWAY_PORT=18080
base="http://127.0.0.1:$GATEWAY_PORT"
export MOCK_A_DELAY=100ms MOCK_B_DELAY=100ms MOCK_B_STATUS=200 MOCK_B_RECOVER_AFTER=0s
go build -trimpath -o "$tmp/" ./cmd/...

printf '{"models":[]}\n' > "$tmp/invalid.json"
if "$tmp/gateway" -config "$tmp/invalid.json" > "$tmp/invalid.log" 2>&1 ||
    ! grep -q 'configure at least one logical model' "$tmp/invalid.log"; then
    printf 'Invalid configuration was not rejected with the expected diagnostic\n' >&2
    exit 1
fi
printf 'Invalid configuration rejected before listening\n'

if [[ "$mode" == compose ]]; then
    export MOCK_A_STATUS=200 MOCK_A_RECOVER_AFTER=0s
    docker compose -p "$project" build gateway
else
    sed -e 's/:8081/:18081/g' -e 's/:8082/:18082/g' config/local.json > "$tmp/gateway.json"
fi

for scenario in load recovery; do
    printf '\nRunning %s on %s\n' "$scenario" "$mode"
    export MOCK_A_STATUS=200 MOCK_A_RECOVER_AFTER=0s
    if [[ "$scenario" == recovery ]]; then
        export MOCK_A_STATUS=503 MOCK_A_RECOVER_AFTER=8s
    fi
    started=$SECONDS
    if [[ "$mode" == compose ]]; then
        docker compose -p "$project" up -d --no-build --wait --wait-timeout 30
    else
        "$tmp/mock" -listen 127.0.0.1:18081 -name mock-a -model demo-instruct-a \
            -status "$MOCK_A_STATUS" -recover-after "$MOCK_A_RECOVER_AFTER" > "$tmp/a.log" 2>&1 &
        pids+=("$!")
        "$tmp/mock" -listen 127.0.0.1:18082 -name mock-b -model demo-instruct-b > "$tmp/b.log" 2>&1 &
        pids+=("$!")
        for port in 18081 18082; do
            until "$tmp/check" -scenario ready -url "http://127.0.0.1:$port" 2>/dev/null; do
                if (( SECONDS - started >= 30 )); then
                    cat "$tmp/a.log" "$tmp/b.log" >&2
                    exit 1
                fi
                sleep 0.05
            done
        done
        "$tmp/gateway" -listen "127.0.0.1:$GATEWAY_PORT" -config "$tmp/gateway.json" > "$tmp/gateway.log" 2>&1 &
        pids+=("$!")
        until "$tmp/check" -scenario ready -url "$base" 2>/dev/null; do
            if (( SECONDS - started >= 30 )); then
                cat "$tmp/gateway.log" >&2
                exit 1
            fi
            sleep 0.05
        done
    fi
    printf 'Stand ready after %d s (whole seconds)\n' "$((SECONDS - started))"
    "$tmp/check" -scenario "$scenario" -url "$base"
    if [[ "$mode" == compose ]]; then
        docker compose -p "$project" down --remove-orphans
    else
        for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
        for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
        pids=()
    fi
done

if [[ "$mode" == native ]]; then
    cat > "$tmp/tls.cnf" <<'CONFIG'
[req]
prompt = no
distinguished_name = subject
x509_extensions = extensions
[subject]
CN = 127.0.0.1
[extensions]
subjectAltName = IP:127.0.0.1
CONFIG
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 -config "$tmp/tls.cnf" \
        -keyout "$tmp/key.pem" -out "$tmp/cert.pem" > "$tmp/tls.log" 2>&1
    "$tmp/gateway" -listen "127.0.0.1:$GATEWAY_PORT" -config "$tmp/gateway.json" \
        -tls-cert "$tmp/cert.pem" -tls-key "$tmp/key.pem" > "$tmp/gateway.log" 2>&1 &
    pids+=("$!")
    started=$SECONDS
    until curl -fsS --cacert "$tmp/cert.pem" "https://127.0.0.1:$GATEWAY_PORT/health/ready" >/dev/null 2>&1; do
        if (( SECONDS - started >= 5 )); then
            cat "$tmp/gateway.log" >&2
            exit 1
        fi
        sleep 0.05
    done
    curl -fsS --cacert "$tmp/cert.pem" -H "Authorization: Bearer $GATEWAY_TOKEN" \
        "https://127.0.0.1:$GATEWAY_PORT/v1/models" | grep -q '"id":"demo"'
    printf 'HTTPS readiness and authorized model list verified with certificate validation\n'
fi
