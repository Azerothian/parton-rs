#!/usr/bin/env bash
# Runs the tests that need Postgres, SpiceDB and Temporal (crates/parton-spicedb/tests/stack.rs,
# and any `cargo test` arguments you pass) on this machine's test foundation, in a run of
# their own: an own PostgreSQL (roles are cluster-wide), a Temporal namespace, an in-memory SpiceDB
# container and a RustFS (S3) container
# labelled with the run. Everything the run made is removed on exit; the foundation is left up.
#
#   test-support/spicedb-stack.sh                         # -p parton-spicedb --test stack --test connection --test copy_ddl --test watch
#   test-support/spicedb-stack.sh -p parton-data          # other tests, same environment
#
# FOUNDATION: the foundation scripts (default ~/dev/billing/test-support/foundation).
# CARGO_WRAPPER: how to run cargo (default /var/tmp/parton-cargo.sh; /var/tmp/dev-cargo.sh
# when Cargo.toml patches in sibling checkouts).
# PARTON_DOCKER_EXTRA: more `docker run` arguments for the cargo container, e.g.
# `-v $(command -v node):/usr/local/bin/node:ro` for examples/parton-server's ui_live test.
# In CI, give `cargo test` the same variables (DATABASE_URL, SPICEDB_ENDPOINT,
# SPICEDB_PRESHARED_KEY) from throwaway services instead.
set -euo pipefail
F=${FOUNDATION:-$HOME/dev/billing/test-support/foundation}
SPICEDB_IMAGE=${SPICEDB_IMAGE:-harbor.bne1.ouchi.com.au/docker.io/authzed/spicedb:v1.57.1}
RUSTFS_IMAGE=${RUSTFS_IMAGE:-harbor.bne1.ouchi.com.au/docker.io/rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c}
HERE=$(cd "$(dirname "$0")/.." && pwd)
cd "$HERE"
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
for _ in $(seq 1 60); do
  docker logs "$RUN_ID-spicedb" 2>&1 | grep -q 'grpc server started serving' && break
  sleep 0.5
done
ARGS=("$@")
[ ${#ARGS[@]} -eq 0 ] && ARGS=(-p parton-spicedb --test stack --test connection --test copy_ddl --test watch)
# parton-spicedb's connection test and parton-authz's objects test pause (and restart) a SpiceDB
# of their own through the Docker socket (curl to the Engine API): only those runs get the socket.
RESTART_ARGS=""
if [[ " ${ARGS[*]} " == *" parton-spicedb "* || " ${ARGS[*]} " == *" parton-authz "* ]]; then
  docker run -d --name "$RUN_ID-spicedb-restart" --network "$FOUNDATION_NET" \
    --label "ouchi.com.au/task=parton-rs" --label "$RUN_LABEL" \
    --cpus 1 --memory 256m --memory-swap 256m \
    -e SPICEDB_GRPC_PRESHARED_KEY="$KEY" "$SPICEDB_IMAGE" serve --datastore-engine memory >/dev/null
  RESTART_ARGS="-v /var/run/docker.sock:/var/run/docker.sock --group-add $(stat -c %g /var/run/docker.sock) \
-e SPICEDB_RESTART_ENDPOINT=http://$RUN_ID-spicedb-restart:50051 -e SPICEDB_RESTART_CONTAINER=$RUN_ID-spicedb-restart"
  for _ in $(seq 1 60); do
    docker logs "$RUN_ID-spicedb-restart" 2>&1 | grep -q 'grpc server started serving' && break
    sleep 0.5
  done
fi
PARTON_DOCKER_ARGS="--network $FOUNDATION_NET --label $RUN_LABEL -e DATABASE_URL=$DATABASE_URL \
-e SPICEDB_ENDPOINT=http://$RUN_ID-spicedb:50051 -e SPICEDB_PRESHARED_KEY=$KEY \
-e TEMPORAL_ADDRESS=$TEMPORAL_ADDRESS -e TEMPORAL_NAMESPACE=$TEMPORAL_NAMESPACE \
-e S3_ENDPOINT=http://$RUN_ID-rustfs:9000 -e S3_BUCKET=parton-files -e S3_REGION=us-east-1 \
-e S3_ACCESS_KEY_ID=$S3_KEY -e S3_SECRET_ACCESS_KEY=$S3_SECRET $RESTART_ARGS ${PARTON_DOCKER_EXTRA:-}" \
  "${CARGO_WRAPPER:-/var/tmp/parton-cargo.sh}" cargo test "${ARGS[@]}" -- --nocapture || {
  status=$?
  # tests that turn on auto_explain for their databases (parton-authz's held
  # test): a slow statement's plan is logged when it ends, so give the ones
  # still running (the failed test's) up to 5 min, then print the plans
  pg() { docker exec "$RUN_ID-pg" psql -U postgres -qAtX -c "$1" 2>/dev/null; }
  if [ "$(pg "SELECT count(*) FROM pg_db_role_setting WHERE array_to_string(setconfig, ',') LIKE '%auto_explain%'")" != 0 ]; then
    for _ in $(seq 1 60); do
      [ "$(pg "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND backend_type = 'client backend' \
        AND pid <> pg_backend_pid() AND now() - query_start > interval '5 s'")" = 0 ] && break
      sleep 5
    done
    echo "--- slow statements' plans ($RUN_ID-pg, auto_explain) ---" >&2
    docker logs "$RUN_ID-pg" 2>&1 | grep -A120 'plan:' | head -3000 >&2 || true
  fi
  exit "$status"
}
