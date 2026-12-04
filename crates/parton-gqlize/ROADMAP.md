# parton-gqlize roadmap

Goal: gqlize on the wire. A gqlize client (queries, mutations, codegen from
the SDL, schema checks) cannot tell this crate from gqlize. Proven by
differential tests against gqlize `1da6332` (see `conformance/README.md`).

Models are gqlize-style definitions (runtime data, like ormize), so the data
layer is dynamic: sea-query statements on the parton-sea-orm connection, not
compiled SeaORM entities.

| Phase | Scope | Status |
| --- | --- | --- |
| 0 | Reference harness, fixtures and goldens; definitions; Sequelize-style model resolution (`id` first, timestamps, foreign keys); schema IR; graphql-js `printSchema` port | done: `basic` and `types` SDL byte-identical |
| 1 | Read path: tables from definitions, `models` connections (`where` with every portable operator, `orderBy` with the primary-key tiebreaker, `first`/`after`/`last`/`before`, `total`, `pageInfo`), relationships and `include` (`required`, nested `where`/`orderBy`), `node(id)`, global ids and cursors, `GLOBAL_ID_TYPE_MISMATCH` | next |
| 2 | Mutations: create/update(limit)/delete/select, nested relationship verbs (create/update/add/set/remove/delete/restore/select), serial execution of nested mutation fields, one transaction per operation | |
| 3 | Permissions: build-time gates (per-role schemas), row `scope`, the role-based rules compiler, `AuthUser` from parton-axum-oauth | |
| 4 | Soft delete (`deleted`, `restore`), belongsToMany and through models, class and instance methods (`classMethods`, `apply`), hooks and events, deprecations, overrides | |
| 5 | CSV (export field, `createCsv`/`updateCsv`/`deleteCsv`, `csvImport`, multipart uploads), remaining scalars, id/cursor codecs, schema artifacts | |

Each phase adds fixtures that exercise it, regenerates goldens from gqlize,
and is done when every golden matches.
