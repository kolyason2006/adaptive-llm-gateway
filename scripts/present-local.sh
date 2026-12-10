#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

for tool in docker go ollama curl openssl; do
    command -v "$tool" >/dev/null || { printf 'Нужна команда %s.\n' "$tool" >&2; exit 1; }
done
docker info --format '{{.ServerVersion}}' >/dev/null || {
    printf 'Запустите Docker Desktop и повторите команду.\n' >&2
    exit 1
}

compose=(docker compose -p llm-gateway-local -f compose.inference.yaml)
work=$(mktemp -d)
pids=()
cleanup() {
    for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
    for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
    rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
wait_url() {
    local url=$1
    for ((attempt=0; attempt<100; attempt++)); do
        curl -fsS --noproxy '*' --max-time 1 "$url" -o /dev/null 2>/dev/null && return 0
        sleep .2
    done
    printf 'Сервис не отвечает: %s\n' "$url" >&2
    return 1
}
assert_port_free() {
    if curl -sS --noproxy '*' --max-time 1 "http://127.0.0.1:$1/" -o /dev/null 2>/dev/null; then
        printf 'Порт %s уже занят.\n' "$1" >&2
        exit 1
    fi
}

gateway_port=${GATEWAY_PORT:-8080}
base="http://127.0.0.1:$gateway_port"
for port in "$gateway_port" 11441 11442 11451 11452; do assert_port_free "$port"; done

go build -o "$work/" ./cmd/gateway ./cmd/inference
"${compose[@]}" up -d
wait_url http://127.0.0.1:16333/readyz
wait_url http://127.0.0.1:19090/-/ready
wait_url http://127.0.0.1:13000/api/health
"${compose[@]}" exec -T redis redis-cli ping | grep -Fxq PONG

export GATEWAY_REDIS_ADDR=127.0.0.1:16379
export GATEWAY_QDRANT_URL=http://127.0.0.1:16333
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:14318
export GATEWAY_TOKEN="${GATEWAY_TOKEN:-$(openssl rand -hex 24)}"
model=qwen3:0.6b
for port in 11451 11452; do
    OLLAMA_HOST=127.0.0.1:$port OLLAMA_NO_CLOUD=1 OLLAMA_NUM_PARALLEL="${OLLAMA_NUM_PARALLEL:-1}" \
        OLLAMA_MAX_QUEUE="${OLLAMA_MAX_QUEUE:-512}" OLLAMA_CONTEXT_LENGTH="${OLLAMA_CONTEXT_LENGTH:-2048}" \
        OLLAMA_KEEP_ALIVE=30m ollama serve >"$work/ollama-$port.log" 2>&1 &
    pids+=("$!")
    if ! wait_url "http://127.0.0.1:$port/api/version"; then cat "$work/ollama-$port.log" >&2; exit 1; fi
    if [[ "$port" == 11451 ]]; then
        OLLAMA_HOST=127.0.0.1:$port ollama show "$model" >/dev/null 2>&1 ||
            OLLAMA_HOST=127.0.0.1:$port ollama pull "$model"
    fi
    curl -fsS --noproxy '*' --max-time 90 "http://127.0.0.1:$port/api/generate" \
        -H 'Content-Type: application/json' --data "{\"model\":\"$model\",\"keep_alive\":\"30m\",\"stream\":false}" -o /dev/null
done

"$work/inference" -id inference-a -listen 127.0.0.1:11441 -upstream http://127.0.0.1:11451 &
pids+=("$!")
"$work/inference" -id inference-b -listen 127.0.0.1:11442 -upstream http://127.0.0.1:11452 &
pids+=("$!")
wait_url http://127.0.0.1:11441/health/load
wait_url http://127.0.0.1:11442/health/load
"$work/gateway" -listen "127.0.0.1:$gateway_port" -config config/inference.json &
pids+=("$!")
wait_url "$base/health/ready"

printf 'Токен для входа: %s\n' "$GATEWAY_TOKEN"
if [[ "${1:-}" != --no-open ]]; then
    open "$base/"
fi
printf 'Панель: %s/\nGrafana: http://127.0.0.1:13000/d/llm-gateway/gateway\n' "$base"
printf 'Ctrl+C останавливает шлюз и инференсы. Сервисы Docker можно остановить командой:\n'
printf 'docker compose -p llm-gateway-local -f compose.inference.yaml stop\n'
while true; do
    for pid in "${pids[@]}"; do
        kill -0 "$pid" 2>/dev/null || { printf 'Один из процессов стенда завершился.\n' >&2; exit 1; }
    done
    sleep 1
done
