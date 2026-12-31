#!/usr/bin/env bash
set -euo pipefail

SCYLLA_PORT="${SCYLLA_PORT:-9042}"
SCYLLA_HOST="${SCYLLA_HOST:-127.0.0.1}"
SCYLLA_IMAGE="${SCYLLA_IMAGE:-scylladb/scylla:2025.4}"
MAX_WAIT_SECONDS="${MAX_WAIT_SECONDS:-120}"
LABEL_KEY="scylla-migrate-dev"

if [[ -z "${SKIP_DOCKER:-}" ]]; then
  # Only stop containers previously launched by this script.
  while IFS= read -r container_id; do
    if [[ -n "${container_id}" ]]; then
      echo >&2 "Stopping existing scylla-migrate dev container ${container_id}..."
      docker rm -f "${container_id}" >/dev/null
    fi
  done < <(docker ps -aq --filter "label=${LABEL_KEY}=true")

  CONTAINER_NAME="scylla_migrate_dev_$(date '+%s')"

  docker run \
    --rm \
    --detach \
    --label "${LABEL_KEY}=true" \
    --publish "127.0.0.1:${SCYLLA_PORT}:9042" \
    --name "${CONTAINER_NAME}" \
    --hostname "${CONTAINER_NAME}" \
    "${SCYLLA_IMAGE}" \
    --developer-mode 1 \
    --smp 1 \
    --broadcast-rpc-address 127.0.0.1 >/dev/null

  echo >&2 "Waiting up to ${MAX_WAIT_SECONDS}s for ScyllaDB (${CONTAINER_NAME}) to become ready..."

  elapsed=0
  until docker exec "${CONTAINER_NAME}" cqlsh -e "describe cluster" >/dev/null 2>&1; do
    if [[ "$(docker inspect -f '{{.State.Running}}' "${CONTAINER_NAME}" 2>/dev/null || echo false)" != "true" ]]; then
      echo >&2 "ScyllaDB container '${CONTAINER_NAME}' exited unexpectedly."
      exit 1
    fi
    if (( elapsed >= MAX_WAIT_SECONDS )); then
      echo >&2 "Timed out after ${MAX_WAIT_SECONDS}s waiting for ScyllaDB."
      docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
      exit 1
    fi
    sleep 3
    elapsed=$((elapsed + 3))
  done

  echo >&2 "ScyllaDB is ready on ${SCYLLA_HOST}:${SCYLLA_PORT}!"
else
  echo >&2 "Skipping Docker (SKIP_DOCKER is set). Assuming ScyllaDB is already running."
fi

echo "SCYLLA_URI=${SCYLLA_HOST}:${SCYLLA_PORT}"
