#!/bin/sh
set -eu
cd "$(dirname "$0")"
stamp=$(mktemp -d)
project="qd399-$(basename "$stamp" | tr '[:upper:].' '[:lower:]-')"
compose() { docker compose --project-name "$project" "$@"; }
cleanup() {
    status=$?
    trap - EXIT
    compose down --remove-orphans || status=1
    containers=$(docker ps -aq --filter "label=com.docker.compose.project=$project") || status=1
    networks=$(docker network ls -q --filter "label=com.docker.compose.project=$project") || status=1
    rmdir "$stamp" || status=1
    if [ -n "$containers$networks" ]; then status=1; fi
    printf 'project=%s containers=%s networks=%s cleanup_exit=%s\n' "$project" "${containers:-0}" "${networks:-0}" "$status"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
docker image inspect --format '{{.Id}} {{.Os}}/{{.Architecture}}' "${CALIBRATION_IMAGE:-solo-lite-verifier:20261126-v3}"
compose up -d broker range sequence
status=0
compose run --rm --no-deps -T client || status=$?
printf 'demo_exit=%s\n' "$status"
exit "$status"
