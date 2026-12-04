#!/bin/bash
# Regenerate golden files from the real gqlize.
#
#   GQLIZE_SRC=/path/to/gqlize regen.sh tests/conformance/fixtures/basic.json ...
#
# GQLIZE_SRC is a checkout of github.com/Azerothian/gqlize at the commit named in
# GQLIZE_COMMIT below, with `pnpm install` and `pnpm build` done (and sqlite3's
# native module built). The harness runs in node:24 with that checkout mounted.
set -euo pipefail
GQLIZE_COMMIT=1da633259e3f403a2247b7223a98fb773c061ac0
here=$(cd "$(dirname "$0")" && pwd)
crate=$(dirname "$here")
src=${GQLIZE_SRC:?set GQLIZE_SRC to a gqlize checkout}
actual=$(git -C "$src" rev-parse HEAD)
if [ "$actual" != "$GQLIZE_COMMIT" ]; then
  echo "gqlize checkout is at $actual, expected $GQLIZE_COMMIT" >&2
  exit 1
fi
image=${NODE_IMAGE:-node:24-bookworm}
for fixture in "$@"; do
  name=$(basename "$fixture" .json)
  out="$crate/tests/conformance/golden/$name.json"
  docker run --rm -u "$(id -u):$(id -g)" \
    -v "$src:/src:ro" -v "$here:/conformance:ro" -v "$crate/tests/conformance/fixtures:/fixtures:ro" \
    -e NODE_PATH=/src/examples/gqlize-basic/node_modules -e HOME=/tmp \
    -w /src/examples/gqlize-basic "$image" \
    node -r @swc-node/register /conformance/harness.ts "/fixtures/$name.json" > "$out.tmp"
  mv "$out.tmp" "$out"
  echo "wrote $out"
done
