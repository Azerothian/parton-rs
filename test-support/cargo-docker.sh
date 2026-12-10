#!/usr/bin/env bash
# Repo-local Docker cargo runner used by `test-support/spicedb-stack.sh` when
# `cargo` is not available on the host (or when `PARTON_STACK_IN_DOCKER=1`).
#
#   PARTON_DOCKER_ARGS="--network ... -e DATABASE_URL=..." \
#     test-support/cargo-docker.sh cargo test -p parton-spicedb
#
# Environment overrides:
#   RUST_IMAGE          Rust container image (default: mcr.microsoft.com/devcontainers/rust:2-1-trixie)
#   PARTON_DOCKER_ARGS  Extra arguments passed to `docker run`
set -euo pipefail

HERE=$(cd "$(dirname "$0")/.." && pwd)
RUST_IMAGE=${RUST_IMAGE:-mcr.microsoft.com/devcontainers/rust:2-1-trixie}
CARGO_HOME_HOST=${CARGO_HOME:-$HOME/.cargo}
mkdir -p "$CARGO_HOME_HOST"

EXTRA=()
if [ -n "${PARTON_DOCKER_ARGS:-}" ]; then
  # shellcheck disable=SC2206
  EXTRA=($PARTON_DOCKER_ARGS)
fi

PROTOC_ENV=()
if [ -n "${PROTOC:-}" ]; then
  PROTOC_ENV=(-e "PROTOC=$PROTOC")
else
  vendored=$(ls -1 "$CARGO_HOME_HOST"/registry/src/index.crates.io-*/protoc-bin-vendored-linux-x86_64-*/bin/protoc 2>/dev/null | tail -n1 || true)
  if [ -n "$vendored" ]; then
    PROTOC_ENV=(-e "PROTOC=/cargo${vendored#"$CARGO_HOME_HOST"}")
  fi
fi

CARGO_BUILD_JOBS_VAL=${CARGO_BUILD_JOBS:-4}
MEM_LIMIT_ARGS=()
if [ -r /proc/meminfo ]; then
  half_mb=$(awk '/^MemTotal:/ { printf "%d", ($2 / 1024) / 2 }' /proc/meminfo)
  if [ "${half_mb:-0}" -gt 512 ]; then
    MEM_LIMIT_ARGS=(--memory "${half_mb}m" --memory-swap "${half_mb}m")
  fi
fi

exec docker run --rm \
  --user "$(id -u):$(id -g)" \
  "${MEM_LIMIT_ARGS[@]}" \
  -v "$HERE:$HERE" \
  -v "$CARGO_HOME_HOST:/cargo" \
  -w "$HERE" \
  -e CARGO_HOME=/cargo \
  -e CARGO_BUILD_JOBS="$CARGO_BUILD_JOBS_VAL" \
  -e HOME=/tmp \
  "${PROTOC_ENV[@]}" \
  "${EXTRA[@]}" \
  "$RUST_IMAGE" \
  "$@"
