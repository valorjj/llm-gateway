#!/usr/bin/env bash
# Throwaway Redis for integration tests (port 16379).
#   scripts/test-redis.sh up     start (idempotent)
#   scripts/test-redis.sh down   stop and remove
# Then: TEST_REDIS_ADDR=localhost:16379 go test -race ./internal/<pkg>/...
set -euo pipefail

NAME=llmgw-test-redis
PORT=16379

case "${1:-}" in
  up)
    if docker ps --format '{{.Names}}' | grep -qx "$NAME"; then
      echo "$NAME already running on localhost:$PORT"
    else
      docker run --rm -d --name "$NAME" -p "$PORT:6379" redis:7-alpine >/dev/null
      echo "$NAME started on localhost:$PORT"
    fi
    ;;
  down)
    docker stop "$NAME" >/dev/null 2>&1 && echo "$NAME stopped" || echo "$NAME not running"
    ;;
  *)
    echo "usage: $0 up|down" >&2
    exit 2
    ;;
esac
