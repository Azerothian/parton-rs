# AGENTS.md: @parton/ui (packages/ui)

Rules for `packages/ui/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

- `packages/ui` is the client side of the wire parton promises
  (`/graphql.api`, `/auth.api/*`, `/gqljdt.api/<roleHex>`, the `getPage`
  shape, graphql-jtd 4.0): both sides are in this repo, so a change to one
  changes the other in the same commit. Fix a mismatch on the side that
  breaks the promise (docs/specifications.md §31 lists the wire). The UI
  sends JSON POSTs as `application/json` and multipart with
  `GraphQL-Require-Preflight`; never loosen the server's guards for it.
  Build and test it inside `packages/ui` (node >= 24, pnpm 9: `pnpm install`,
  `pnpm build`, `pnpm type-check`, `pnpm lint`, `pnpm format:check`,
  `pnpm test`); don't commit `node_modules` or `dist`. After a change to
  parton-gqljdt, gqlize's schema or parton-items' page, run the live test
  (`test-support/spicedb-stack.sh -p parton-server --test ui_live` with
  `PARTON_DOCKER_EXTRA="-v $(command -v node):/usr/local/bin/node:ro"`, and
  `-e PARTON_UI_FIXTURES=$PWD/packages/ui/__tests__/fixtures` in it to
  refresh the fixtures the UI's contract tests use).
