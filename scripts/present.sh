#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export GATEWAY_TOKEN="${GATEWAY_TOKEN:-$(openssl rand -hex 24)}"
export GATEWAY_PORT="${GATEWAY_PORT:-8080}"
export MOCK_A_DELAY=600ms MOCK_B_DELAY=900ms
export MOCK_A_STATUS=200 MOCK_B_STATUS=200
export MOCK_A_RECOVER_AFTER=0s MOCK_B_RECOVER_AFTER=0s
docker compose build gateway
docker compose up -d --no-build --wait --wait-timeout 30
url="http://127.0.0.1:$GATEWAY_PORT/"
if [[ "${1:-}" == "--check" ]]; then
    curl -fsS "http://127.0.0.1:$GATEWAY_PORT/" >/dev/null
    printf 'Presentation page is ready\n'
else
    printf 'Токен для входа: %s\n' "$GATEWAY_TOKEN"
    if [[ "$(uname)" == Darwin ]]; then
        open "$url"
    elif command -v xdg-open >/dev/null; then
        xdg-open "$url"
    else
        printf 'Панель: %s\n' "$url"
    fi
fi
