# gqlize conformance

parton-gqlize is checked against the real gqlize, pinned to the commit in
`regen.sh` (`GQLIZE_COMMIT`).

- `tests/conformance/fixtures/<name>.json`: the input. gqlize-style
  definitions (column types are Sequelize `DataTypes` names), seed rows, and
  GraphQL cases run in order against one database.
- `tests/conformance/golden/<name>.json`: what gqlize produced for it: the
  printed SDL and the response to every case. Committed, so `cargo test` needs
  no Node.
- `harness.ts`: runs one fixture through gqlize (Sequelize on in-memory
  SQLite) and prints the golden JSON.

## Regenerating goldens

After adding or changing a fixture, or moving the gqlize pin:

```sh
# once: a gqlize checkout at GQLIZE_COMMIT, installed and built
git clone https://github.com/Azerothian/gqlize && cd gqlize
git checkout <GQLIZE_COMMIT>
pnpm install && pnpm build
# pnpm 11 skips unapproved build scripts: build sqlite3's native module
(cd node_modules/.pnpm/sqlite3@*/node_modules/sqlite3 && npx node-gyp rebuild)

# then, from crates/parton-gqlize
GQLIZE_SRC=/path/to/gqlize conformance/regen.sh tests/conformance/fixtures/<name>.json
```

`NODE_IMAGE` picks the Node 24 image (default `node:24-bookworm`). Review the
golden diff like code: it is gqlize's behaviour that the Rust side must match.
