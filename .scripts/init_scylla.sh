#!/usr/bin/env bash
set -x
set -eo pipefail

# Check if custom environment variables have been set, otherwise default
SCYLLA_PORT="${SCYLLA_PORT:=9042}"
SCYLLA_HOST="${SCYLLA_HOST:=127.0.0.1}"

# Allow to skip Docker if a dockerized ScyllaDB database is already running
if [[ -z "${SKIP_DOCKER}" ]]
then
  # If a scylla container is running, print instructions to kill it and exit
  RUNNING_SCYLLA_CONTAINER=$(docker ps --filter 'name=scylla' --format '{{.ID}}')
  if [[ -n $RUNNING_SCYLLA_CONTAINER ]]; then
    echo >&2 "there is a scylla container already running, killing it..."
    docker kill "${RUNNING_SCYLLA_CONTAINER}"
  fi

  CONTAINER_NAME="scylla_$(date '+%s')"

  # Launch scylla using Docker.
  docker run \
    -p 9042:9042 \
    --name "${CONTAINER_NAME}" \
    --hostname "${CONTAINER_NAME}" \
    -d scylladb/scylla \
    --developer-mode 1 \
    --smp 1 \
    --broadcast-rpc-address 127.0.0.1

  >&2 echo "Waiting for ScyllaDB to start (this usually takes 30-60 seconds)..."

  # Keep pinging ScyllaDB using cqlsh inside the container until it's ready
  until docker exec "${CONTAINER_NAME}" cqlsh -e "describe cluster" > /dev/null 2>&1; do
    >&2 echo "ScyllaDB is still unavailable - sleeping"
    sleep 3
  done

  >&2 echo "ScyllaDB is up and running on port ${SCYLLA_PORT}!"
else
  >&2 echo "Skipping Docker. Assuming ScyllaDB is running."
fi

export SCYLLA_URI="$SCYLLA_HOST:${SCYLLA_PORT}"