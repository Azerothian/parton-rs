#!/usr/bin/env bash
# Runs the stack tests that need Postgres, SpiceDB, Temporal and RustFS (S3).
#
#   test-support/spicedb-stack.sh                         # -p parton-spicedb --test stack --test connection --test copy_ddl --test watch
#   test-support/spicedb-stack.sh -p parton-graphql       # other tests, same environment
#
# Reuses established setups when present, and provisions anything missing in
# throwaway per-run Docker containers torn down on exit:
#
# 1. Established external foundation: if `FOUNDATION` is explicitly set (or
#    `~/dev/billing/test-support/foundation` exists alongside `CARGO_WRAPPER`
#    or `/var/tmp/parton-cargo.sh`) and `PARTON_LOCAL_STACK` is not `1`, uses
#    that foundation (`up.sh` / `run-env.sh` / `teardown.sh`).
# 2. Repo-local stack (default everywhere else, or with `PARTON_LOCAL_STACK=1`):
#    - Reuses any service already supplied via env vars (`DATABASE_URL`,
#      `SPICEDB_ENDPOINT` + `SPICEDB_PRESHARED_KEY`, `S3_ENDPOINT` +
#      `S3_ACCESS_KEY_ID` + `S3_SECRET_ACCESS_KEY`, `TEMPORAL_ADDRESS`).
#    - Reuses an established local Temporal server on `127.0.0.1:7233` (unless
#      `PARTON_OWN_TEMPORAL=1`) with an isolated per-run namespace deleted on
#      exit; otherwise starts a per-run Temporal dev server container.
#    - Starts per-run throwaway Postgres, SpiceDB, RustFS (and a restartable
#      SpiceDB for `parton-spicedb` / `parton-authz`) containers, and removes
#      every container, temporary namespace and network it created on exit.
#    - Runs `cargo test` natively on the host when `cargo` is available (using
#      `~/.cargo/bin` and auto-detecting `protoc`); set `CARGO_WRAPPER` or
#      `PARTON_STACK_IN_DOCKER=1` to run cargo inside Docker instead.
#
# Environment overrides:
#   PARTON_LOCAL_STACK     Set to `1` to force the repo-local stack even if an
#                          external foundation exists on the machine.
#   PARTON_OWN_TEMPORAL    Set to `1` to always start a per-run Temporal dev
#                          server instead of reusing `127.0.0.1:7233`.
#   PARTON_STACK_IN_DOCKER Set to `1` to run `cargo test` inside Docker
#                          (`test-support/cargo-docker.sh` or `CARGO_WRAPPER`).
#   FOUNDATION             Path to an external foundation directory.
#   CARGO_WRAPPER          Custom cargo runner (invoked with `PARTON_DOCKER_ARGS`).
#   PARTON_DOCKER_EXTRA    Extra `docker run` arguments for Docker cargo runs.
#   POSTGRES_IMAGE         Default: postgres:18
#   SPICEDB_IMAGE          Default: authzed/spicedb:v1.57.1
#   RUSTFS_IMAGE           Default: rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c
#   TEMPORAL_IMAGE         Default: temporalio/admin-tools:1.32.2
#   CARGO_BUILD_JOBS       Max parallel rustc jobs (default: 4, to keep RAM bounded)
set -euo pipefail

export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-4}

HERE=$(cd "$(dirname "$0")/.." && pwd)
cd "$HERE"

POSTGRES_IMAGE=${POSTGRES_IMAGE:-postgres:18}
SPICEDB_IMAGE=${SPICEDB_IMAGE:-authzed/spicedb:v1.57.1}
RUSTFS_IMAGE=${RUSTFS_IMAGE:-rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c}
TEMPORAL_IMAGE=${TEMPORAL_IMAGE:-temporalio/admin-tools:1.32.2}

ARGS=("$@")
[ ${#ARGS[@]} -eq 0 ] && ARGS=(-p parton-spicedb --test stack --test connection --test copy_ddl --test watch)

NEEDS_RESTART=0
if [[ " ${ARGS[*]} " == *" parton-spicedb "* || " ${ARGS[*]} " == *" parton-authz "* ]]; then
  NEEDS_RESTART=1
fi

dump_auto_explain() {
  local pg_container="$1"
  [ -n "$pg_container" ] || return 0
  pg() { docker exec "$pg_container" psql -U postgres -qAtX -c "$1" 2>/dev/null; }
  if [ "$(pg "SELECT count(*) FROM pg_db_role_setting WHERE array_to_string(setconfig, ',') LIKE '%auto_explain%'")" != 0 ]; then
    for _ in $(seq 1 60); do
      [ "$(pg "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND backend_type = 'client backend' \
        AND pid <> pg_backend_pid() AND now() - query_start > interval '5 s'")" = 0 ] && break
      sleep 5
    done
    echo "--- slow statements' plans ($pg_container, auto_explain) ---" >&2
    docker logs "$pg_container" 2>&1 | grep -A120 'plan:' | head -3000 >&2 || true
  fi
}

wait_spicedb() {
  local name="$1"
  for _ in $(seq 1 60); do
    docker logs "$name" 2>&1 | grep -q 'grpc server started serving' && return 0
    sleep 0.5
  done
  echo "spicedb-stack: $name failed to become ready" >&2
  docker logs "$name" >&2 || true
  return 1
}

# ---------------------------------------------------------------------------
# Mode 1: Established external foundation (when explicitly configured or
# present alongside an external cargo wrapper, unless PARTON_LOCAL_STACK=1).
# ---------------------------------------------------------------------------
USE_EXTERNAL_FOUNDATION=0
if [ "${PARTON_LOCAL_STACK:-0}" != "1" ]; then
  if [ -n "${FOUNDATION:-}" ] && [ -x "$FOUNDATION/up.sh" ]; then
    USE_EXTERNAL_FOUNDATION=1
  elif [ -z "${FOUNDATION:-}" ] \
    && [ -x "$HOME/dev/billing/test-support/foundation/up.sh" ] \
    && { [ -n "${CARGO_WRAPPER:-}" ] || [ -x /var/tmp/parton-cargo.sh ]; }; then
    FOUNDATION="$HOME/dev/billing/test-support/foundation"
    USE_EXTERNAL_FOUNDATION=1
  fi
fi

if [ "$USE_EXTERNAL_FOUNDATION" = "1" ]; then
  F="$FOUNDATION"
  "$F/up.sh" >&2
  eval "$("$F/run-env.sh" --task parton-spicedb --own-pg --no-realm)"
  trap '"$F/teardown.sh" "$RUN_ID" >&2' EXIT
  KEY=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
  docker run -d --rm --name "$RUN_ID-spicedb" --network "$FOUNDATION_NET" \
    --label "ouchi.com.au/task=parton-rs" --label "$RUN_LABEL" \
    --cpus 1 --memory 256m --memory-swap 256m \
    -e SPICEDB_GRPC_PRESHARED_KEY="$KEY" "$SPICEDB_IMAGE" serve --datastore-engine memory >/dev/null
  S3_KEY=r$(head -c 8 /dev/urandom | od -An -tx1 | tr -d ' \n')
  S3_SECRET=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
  docker run -d --rm --name "$RUN_ID-rustfs" --network "$FOUNDATION_NET" \
    --label "ouchi.com.au/task=parton-rs" --label "$RUN_LABEL" \
    --cpus 1 --memory 512m --memory-swap 512m \
    --tmpfs /data:mode=1777 --tmpfs /logs:mode=1777 \
    -e RUSTFS_ACCESS_KEY="$S3_KEY" -e RUSTFS_SECRET_KEY="$S3_SECRET" "$RUSTFS_IMAGE" >/dev/null
  wait_spicedb "$RUN_ID-spicedb"
  RESTART_ARGS=""
  if [ "$NEEDS_RESTART" = "1" ]; then
    docker run -d --name "$RUN_ID-spicedb-restart" --network "$FOUNDATION_NET" \
      --label "ouchi.com.au/task=parton-rs" --label "$RUN_LABEL" \
      --cpus 1 --memory 256m --memory-swap 256m \
      -e SPICEDB_GRPC_PRESHARED_KEY="$KEY" "$SPICEDB_IMAGE" serve --datastore-engine memory >/dev/null
    RESTART_ARGS="-v /var/run/docker.sock:/var/run/docker.sock --group-add $(stat -c %g /var/run/docker.sock) \
-e SPICEDB_RESTART_ENDPOINT=http://$RUN_ID-spicedb-restart:50051 -e SPICEDB_RESTART_CONTAINER=$RUN_ID-spicedb-restart"
    wait_spicedb "$RUN_ID-spicedb-restart"
  fi
  RUNNER="${CARGO_WRAPPER:-/var/tmp/parton-cargo.sh}"
  [ -x "$RUNNER" ] || RUNNER="$HERE/test-support/cargo-docker.sh"
  PARTON_DOCKER_ARGS="--network $FOUNDATION_NET --label $RUN_LABEL -e DATABASE_URL=$DATABASE_URL \
-e SPICEDB_ENDPOINT=http://$RUN_ID-spicedb:50051 -e SPICEDB_PRESHARED_KEY=$KEY \
-e TEMPORAL_ADDRESS=$TEMPORAL_ADDRESS -e TEMPORAL_NAMESPACE=$TEMPORAL_NAMESPACE \
-e S3_ENDPOINT=http://$RUN_ID-rustfs:9000 -e S3_BUCKET=parton-files -e S3_REGION=us-east-1 \
-e S3_ACCESS_KEY_ID=$S3_KEY -e S3_SECRET_ACCESS_KEY=$S3_SECRET $RESTART_ARGS ${PARTON_DOCKER_EXTRA:-}" \
    "$RUNNER" cargo test "${ARGS[@]}" -- --nocapture || {
    status=$?
    dump_auto_explain "$RUN_ID-pg"
    exit "$status"
  }
  exit 0
fi

# ---------------------------------------------------------------------------
# Mode 2: Repo-local self-contained Docker stack (reuses established env/local
# services where available and spins up anything missing per run).
# ---------------------------------------------------------------------------
if [ -d "$HOME/.cargo/bin" ]; then
  export PATH="$HOME/.cargo/bin:$PATH"
fi

IN_DOCKER=0
if [ -n "${CARGO_WRAPPER:-}" ] || [ "${PARTON_STACK_IN_DOCKER:-0}" = "1" ] || ! command -v cargo >/dev/null 2>&1; then
  IN_DOCKER=1
fi

RUN_ID="parton-$(head -c 4 /dev/urandom | od -An -tx1 | tr -d ' \n')"
RUN_LABEL="parton.run=$RUN_ID"
RUN_NET=""
OWN_PG=""
CREATED_TEMPORAL_NS=""
CREATED_TEMPORAL_ADDR=""

temporal_cli() {
  if command -v temporal >/dev/null 2>&1; then
    temporal "$@"
  else
    docker run --rm --network host --entrypoint temporal "$TEMPORAL_IMAGE" "$@"
  fi
}

free_port() {
  if command -v python3 >/dev/null 2>&1; then
    python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
  else
    # Fallback: bind ephemeral port via a one-shot node invocation
    node -e 'const s=require("net").createServer(); s.listen(0,"127.0.0.1",()=>{console.log(s.address().port);s.close();});'
  fi
}

container_port() {
  docker port "$1" "$2" | head -n1 | awk -F: '{print $NF}'
}

cleanup() {
  if [ -n "$CREATED_TEMPORAL_NS" ] && [ -n "$CREATED_TEMPORAL_ADDR" ]; then
    temporal_cli operator namespace delete \
      --address "$CREATED_TEMPORAL_ADDR" \
      --namespace "$CREATED_TEMPORAL_NS" --yes >/dev/null 2>&1 || true
  fi
  local cids
  cids=$(docker ps -aq --filter "label=$RUN_LABEL" 2>/dev/null || true)
  if [ -n "$cids" ]; then
    # Unpause first in case a failed test left a container paused.
    docker unpause $cids >/dev/null 2>&1 || true
    docker rm -f $cids >/dev/null 2>&1 || true
  fi
  if [ -n "$RUN_NET" ]; then
    docker network rm "$RUN_NET" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

NET_ARGS=()
if [ "$IN_DOCKER" = "1" ]; then
  RUN_NET="$RUN_ID-net"
  docker network create --label "$RUN_LABEL" "$RUN_NET" >/dev/null
  NET_ARGS=(--network "$RUN_NET")
fi

# 1. PostgreSQL
if [ -n "${DATABASE_URL:-}" ] && [[ "$DATABASE_URL" == postgres* ]]; then
  echo "spicedb-stack: reusing DATABASE_URL" >&2
else
  PG_PASS=$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')
  OWN_PG="$RUN_ID-pg"
  PUB=()
  [ "$IN_DOCKER" = "0" ] && PUB=(-p 127.0.0.1::5432)
  docker run -d --rm --name "$OWN_PG" "${NET_ARGS[@]}" "${PUB[@]}" \
    --label "parton.task=stack" --label "$RUN_LABEL" \
    --cpus 1 --memory 384m --memory-swap 384m \
    --tmpfs /var/lib/postgresql:rw,size=256m \
    -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD="$PG_PASS" -e POSTGRES_DB=parton \
    "$POSTGRES_IMAGE" \
    -c fsync=off -c synchronous_commit=off -c full_page_writes=off -c max_connections=200 >/dev/null
  # Wait on TCP (`-h 127.0.0.1`) so we don't match the temporary Unix-socket
  # initdb phase that shuts down before the real server starts listening.
  pg_ready=0
  for _ in $(seq 1 60); do
    if docker exec -e PGPASSWORD="$PG_PASS" "$OWN_PG" \
      psql -h 127.0.0.1 -U postgres -d parton -qAtX -c 'SELECT 1' >/dev/null 2>&1; then
      pg_ready=1
      break
    fi
    sleep 0.25
  done
  if [ "$pg_ready" != "1" ]; then
    echo "spicedb-stack: postgres ($OWN_PG) failed to become ready" >&2
    docker logs "$OWN_PG" >&2 || true
    exit 1
  fi
  if [ "$IN_DOCKER" = "1" ]; then
    DATABASE_URL="postgres://postgres:$PG_PASS@$OWN_PG:5432/parton"
  else
    PG_PORT=$(container_port "$OWN_PG" 5432/tcp)
    DATABASE_URL="postgres://postgres:$PG_PASS@127.0.0.1:$PG_PORT/parton"
  fi
fi

# 2. SpiceDB (+ optional restartable SpiceDB for parton-spicedb / parton-authz)
if [ -n "${SPICEDB_ENDPOINT:-}" ] && [ -n "${SPICEDB_PRESHARED_KEY:-}" ]; then
  echo "spicedb-stack: reusing SPICEDB_ENDPOINT ($SPICEDB_ENDPOINT)" >&2
  KEY="$SPICEDB_PRESHARED_KEY"
else
  KEY=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
  PUB=()
  [ "$IN_DOCKER" = "0" ] && PUB=(-p 127.0.0.1::50051)
  docker run -d --rm --name "$RUN_ID-spicedb" "${NET_ARGS[@]}" "${PUB[@]}" \
    --label "parton.task=stack" --label "$RUN_LABEL" \
    --cpus 1 --memory 256m --memory-swap 256m \
    -e SPICEDB_GRPC_PRESHARED_KEY="$KEY" "$SPICEDB_IMAGE" serve --datastore-engine memory >/dev/null
  wait_spicedb "$RUN_ID-spicedb"
  if [ "$IN_DOCKER" = "1" ]; then
    SPICEDB_ENDPOINT="http://$RUN_ID-spicedb:50051"
  else
    SPICEDB_PORT=$(container_port "$RUN_ID-spicedb" 50051/tcp)
    SPICEDB_ENDPOINT="http://127.0.0.1:$SPICEDB_PORT"
  fi
  SPICEDB_PRESHARED_KEY="$KEY"
fi

RESTART_DOCKER_ARGS=""
if [ "$NEEDS_RESTART" = "1" ]; then
  if [ -z "${SPICEDB_RESTART_ENDPOINT:-}" ] || [ -z "${SPICEDB_RESTART_CONTAINER:-}" ]; then
    SPICEDB_RESTART_CONTAINER="$RUN_ID-spicedb-restart"
    if [ "$IN_DOCKER" = "1" ]; then
      docker run -d --name "$SPICEDB_RESTART_CONTAINER" "${NET_ARGS[@]}" \
        --label "parton.task=stack" --label "$RUN_LABEL" \
        --cpus 1 --memory 256m --memory-swap 256m \
        -e SPICEDB_GRPC_PRESHARED_KEY="$KEY" "$SPICEDB_IMAGE" serve --datastore-engine memory >/dev/null
      SPICEDB_RESTART_ENDPOINT="http://$SPICEDB_RESTART_CONTAINER:50051"
      RESTART_DOCKER_ARGS="-v /var/run/docker.sock:/var/run/docker.sock --group-add $(stat -c %g /var/run/docker.sock) \
-e SPICEDB_RESTART_ENDPOINT=$SPICEDB_RESTART_ENDPOINT -e SPICEDB_RESTART_CONTAINER=$SPICEDB_RESTART_CONTAINER"
    else
      # Pin a fixed host port so `docker restart` keeps the same endpoint port.
      RESTART_PORT=$(free_port)
      docker run -d --name "$SPICEDB_RESTART_CONTAINER" -p "127.0.0.1:$RESTART_PORT:50051" \
        --label "parton.task=stack" --label "$RUN_LABEL" \
        --cpus 1 --memory 256m --memory-swap 256m \
        -e SPICEDB_GRPC_PRESHARED_KEY="$KEY" "$SPICEDB_IMAGE" serve --datastore-engine memory >/dev/null
      SPICEDB_RESTART_ENDPOINT="http://127.0.0.1:$RESTART_PORT"
    fi
    wait_spicedb "$SPICEDB_RESTART_CONTAINER"
  elif [ "$IN_DOCKER" = "1" ]; then
    RESTART_DOCKER_ARGS="-v /var/run/docker.sock:/var/run/docker.sock --group-add $(stat -c %g /var/run/docker.sock) \
-e SPICEDB_RESTART_ENDPOINT=$SPICEDB_RESTART_ENDPOINT -e SPICEDB_RESTART_CONTAINER=$SPICEDB_RESTART_CONTAINER"
  fi
fi

# 3. RustFS (S3)
if [ -n "${S3_ENDPOINT:-}" ] && [ -n "${S3_ACCESS_KEY_ID:-}" ] && [ -n "${S3_SECRET_ACCESS_KEY:-}" ]; then
  echo "spicedb-stack: reusing S3_ENDPOINT ($S3_ENDPOINT)" >&2
  S3_BUCKET=${S3_BUCKET:-parton-files}
  S3_REGION=${S3_REGION:-us-east-1}
else
  S3_ACCESS_KEY_ID=r$(head -c 8 /dev/urandom | od -An -tx1 | tr -d ' \n')
  S3_SECRET_ACCESS_KEY=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
  S3_BUCKET=parton-files
  S3_REGION=us-east-1
  PUB=()
  [ "$IN_DOCKER" = "0" ] && PUB=(-p 127.0.0.1::9000)
  docker run -d --rm --name "$RUN_ID-rustfs" "${NET_ARGS[@]}" "${PUB[@]}" \
    --label "parton.task=stack" --label "$RUN_LABEL" \
    --cpus 1 --memory 256m --memory-swap 256m \
    --tmpfs /data:mode=1777,size=128m --tmpfs /logs:mode=1777,size=32m \
    -e RUSTFS_ACCESS_KEY="$S3_ACCESS_KEY_ID" -e RUSTFS_SECRET_KEY="$S3_SECRET_ACCESS_KEY" \
    "$RUSTFS_IMAGE" >/dev/null
  if [ "$IN_DOCKER" = "1" ]; then
    S3_ENDPOINT="http://$RUN_ID-rustfs:9000"
    for _ in $(seq 1 40); do
      docker logs "$RUN_ID-rustfs" 2>&1 | grep -qiE 'listening|started|9000' && break
      sleep 0.5
    done
  else
    RUSTFS_PORT=$(container_port "$RUN_ID-rustfs" 9000/tcp)
    S3_ENDPOINT="http://127.0.0.1:$RUSTFS_PORT"
    for _ in $(seq 1 40); do
      curl -s -o /dev/null --max-time 1 "$S3_ENDPOINT/" && break
      sleep 0.25
    done
  fi
fi

# 4. Temporal (reuse explicit TEMPORAL_ADDRESS or local 127.0.0.1:7233 with a
#    per-run namespace; otherwise start a per-run Temporal dev server).
HOST_GATEWAY_ARGS=""
start_own_temporal() {
  local ns="$RUN_ID"
  local pub=()
  [ "$IN_DOCKER" = "0" ] && pub=(-p 127.0.0.1::7233)
  docker run -d --rm --name "$RUN_ID-temporal" "${NET_ARGS[@]}" "${pub[@]}" \
    --label "parton.task=stack" --label "$RUN_LABEL" \
    --cpus 1 --memory 384m --memory-swap 384m \
    --entrypoint temporal "$TEMPORAL_IMAGE" \
    server start-dev --ip 0.0.0.0 --port 7233 --namespace "$ns" --headless >/dev/null
  local probe_addr
  if [ "$IN_DOCKER" = "1" ]; then
    TEMPORAL_ADDRESS="$RUN_ID-temporal:7233"
    probe_addr="$TEMPORAL_ADDRESS"
    for _ in $(seq 1 60); do
      docker run --rm --network "$RUN_NET" --entrypoint temporal "$TEMPORAL_IMAGE" \
        operator namespace describe --address "$probe_addr" --namespace "$ns" >/dev/null 2>&1 && break
      sleep 0.5
    done
  else
    local tport
    tport=$(container_port "$RUN_ID-temporal" 7233/tcp)
    TEMPORAL_ADDRESS="127.0.0.1:$tport"
    for _ in $(seq 1 60); do
      temporal_cli operator namespace describe --address "$TEMPORAL_ADDRESS" --namespace "$ns" >/dev/null 2>&1 && break
      sleep 0.5
    done
  fi
  TEMPORAL_NAMESPACE="$ns"
}

if [ -n "${TEMPORAL_ADDRESS:-}" ]; then
  echo "spicedb-stack: reusing TEMPORAL_ADDRESS ($TEMPORAL_ADDRESS)" >&2
  if [ -z "${TEMPORAL_NAMESPACE:-}" ]; then
    TEMPORAL_NAMESPACE="$RUN_ID"
    temporal_cli operator namespace create \
      --address "$TEMPORAL_ADDRESS" --namespace "$TEMPORAL_NAMESPACE" --retention 24h >/dev/null
    CREATED_TEMPORAL_NS="$TEMPORAL_NAMESPACE"
    CREATED_TEMPORAL_ADDR="$TEMPORAL_ADDRESS"
  fi
elif [ "${PARTON_OWN_TEMPORAL:-0}" != "1" ] \
  && temporal_cli operator namespace list --address 127.0.0.1:7233 >/dev/null 2>&1; then
  echo "spicedb-stack: reusing established local Temporal at 127.0.0.1:7233 (namespace $RUN_ID)" >&2
  TEMPORAL_NAMESPACE="$RUN_ID"
  temporal_cli operator namespace create \
    --address 127.0.0.1:7233 --namespace "$TEMPORAL_NAMESPACE" --retention 24h >/dev/null
  CREATED_TEMPORAL_NS="$TEMPORAL_NAMESPACE"
  CREATED_TEMPORAL_ADDR="127.0.0.1:7233"
  if [ "$IN_DOCKER" = "1" ]; then
    HOST_GATEWAY_ARGS="--add-host=host.docker.internal:host-gateway"
    TEMPORAL_ADDRESS="host.docker.internal:7233"
  else
    TEMPORAL_ADDRESS="127.0.0.1:7233"
  fi
else
  echo "spicedb-stack: starting per-run Temporal dev server (namespace $RUN_ID)" >&2
  start_own_temporal
fi

# 5. Run cargo test
if [ "$IN_DOCKER" = "1" ]; then
  RUNNER="${CARGO_WRAPPER:-$HERE/test-support/cargo-docker.sh}"
  PARTON_DOCKER_ARGS="--network $RUN_NET --label $RUN_LABEL $HOST_GATEWAY_ARGS \
-e DATABASE_URL=$DATABASE_URL \
-e SPICEDB_ENDPOINT=$SPICEDB_ENDPOINT -e SPICEDB_PRESHARED_KEY=$SPICEDB_PRESHARED_KEY \
-e TEMPORAL_ADDRESS=$TEMPORAL_ADDRESS -e TEMPORAL_NAMESPACE=$TEMPORAL_NAMESPACE \
-e S3_ENDPOINT=$S3_ENDPOINT -e S3_BUCKET=$S3_BUCKET -e S3_REGION=$S3_REGION \
-e S3_ACCESS_KEY_ID=$S3_ACCESS_KEY_ID -e S3_SECRET_ACCESS_KEY=$S3_SECRET_ACCESS_KEY \
$RESTART_DOCKER_ARGS ${PARTON_DOCKER_EXTRA:-}" \
    "$RUNNER" cargo test "${ARGS[@]}" -- --nocapture || {
    status=$?
    dump_auto_explain "$OWN_PG"
    exit "$status"
  }
else
  if [ -z "${PROTOC:-}" ] && ! command -v protoc >/dev/null 2>&1; then
    CARGO_HOME_HOST=${CARGO_HOME:-$HOME/.cargo}
    vendored=$(ls -1 "$CARGO_HOME_HOST"/registry/src/index.crates.io-*/protoc-bin-vendored-linux-x86_64-*/bin/protoc 2>/dev/null | tail -n1 || true)
    if [ -n "$vendored" ]; then
      export PROTOC="$vendored"
    fi
  fi
  export DATABASE_URL SPICEDB_ENDPOINT SPICEDB_PRESHARED_KEY
  export TEMPORAL_ADDRESS TEMPORAL_NAMESPACE
  export S3_ENDPOINT S3_BUCKET S3_REGION S3_ACCESS_KEY_ID S3_SECRET_ACCESS_KEY
  if [ "$NEEDS_RESTART" = "1" ]; then
    export SPICEDB_RESTART_ENDPOINT SPICEDB_RESTART_CONTAINER
  fi
  cargo test "${ARGS[@]}" -- --nocapture || {
    status=$?
    dump_auto_explain "$OWN_PG"
    exit "$status"
  }
fi
