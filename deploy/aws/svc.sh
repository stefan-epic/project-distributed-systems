#!/bin/bash
# Controls the one service (store node or gateway container) of an instance; scripts/stack.ts calls it over ssh.
#   svc.sh up                  start the container if it is not running, wait until it is healthy
#   svc.sh recreate K=V ...    start a new container with other environment variables (VARIANT, STORE_W)
#   svc.sh reset               new container with empty data
#   svc.sh rebuild             fetch the source from S3 again, build the image, new container
#   svc.sh kill | start | pause | unpause | exec CMD ...
set -euo pipefail
source /opt/nlam/service.env

wait_healthy() {
  for _ in $(seq 1 120); do
    [ "$(docker inspect -f '{{.State.Health.Status}}' "$SERVICE" 2>/dev/null)" = healthy ] && return 0
    sleep 0.5
  done
  echo "$SERVICE is not healthy" >&2
  return 1
}

run() {
  docker rm -f "$SERVICE" >/dev/null 2>&1 || true
  local extra=()
  for kv in "$@"; do extra+=(-e "$kv"); done
  # shellcheck disable=SC2086
  docker run -d --name "$SERVICE" --env-file /opt/nlam/container.env "${extra[@]}" -p "$PORT:$PORT" $DOCKER_OPTS "$IMAGE" >/dev/null
  wait_healthy
}

case "${1:-}" in
  up)
    case "$(docker inspect -f '{{.State.Status}}' "$SERVICE" 2>/dev/null || echo missing)" in
      running) wait_healthy ;;
      missing) run ;;
      paused) docker unpause "$SERVICE" >/dev/null && wait_healthy ;;
      *) docker start "$SERVICE" >/dev/null && wait_healthy ;;
    esac ;;
  recreate) shift; run "$@" ;;
  reset) docker rm -f "$SERVICE" >/dev/null 2>&1 || true; rm -rf /data/*; run ;;
  rebuild)
    aws s3 cp "s3://$BUCKET/src.zip" /opt/nlam/src.zip --quiet
    rm -rf /opt/nlam/src && unzip -q /opt/nlam/src.zip -d /opt/nlam/src
    docker build -q -f "/opt/nlam/src/$KIND/Dockerfile" -t "$IMAGE" /opt/nlam/src >/dev/null
    run ;;
  kill | pause | unpause) docker "$1" "$SERVICE" >/dev/null ;;
  start) docker start "$SERVICE" >/dev/null ;;
  exec) shift; docker exec "$SERVICE" "$@" ;;
  *) echo "usage: svc.sh up | recreate K=V ... | reset | rebuild | kill | start | pause | unpause | exec CMD ..." >&2; exit 1 ;;
esac
