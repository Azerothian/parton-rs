# @parton/ui

The React client for parton-rs: it loads the caller's role's schema from
`/gqljdt.api`, renders the page at the current path from `getPage`
(parton-items) with the app's layouts and sublayouts, and talks GraphQL to
`/graphql.api` and login / logout to `/auth.api`.

Moved here from the TypeScript parton repository
(github.com/Azerothian/parton, `packages/ui` at commit `20ba6bc`, without its
history) so the UI lives next to the server it talks to. What changed in the
move is listed under [Changes from the TS package](#changes-from-the-ts-package).

## Use

```tsx
import { BaseManager, Placeholder, usePage } from "@parton/ui";

function Main() {
  const { page } = usePage();
  return (
    <>
      <h1>{page?.displayName}</h1>
      <Placeholder name="main" />
    </>
  );
}

createRoot(el).render(
  <BaseManager
    auth // or { to: "/login" } to require a login
    config={{
      endpoint: { host: "/" }, // or "https://api.example/" (+ options.credentials: "include")
      layouts: { "/layouts/main": Main }, // item values.layout → component
      sublayouts: {
        // item values.sublayouts[].path → component
        "/sublayouts/text": React.lazy(() => import("./text")),
      },
      controls: { Loader: Spinner, F404: NotFound },
    }}
  />,
);
```

Or compose it yourself: `PartonUIConfigManager` (schema, client, React
Query), a router, `AuthManager`, `Page`.

### Plugins

A plugin bundles what a feature adds to the UI. The app's own `layouts` /
`sublayouts` above are the built-in `app` plugin, which wins any clash.

```tsx
import { definePartonPlugin, Slot, useT, useNav } from "@parton/ui";

export const news = definePartonPlugin({
  id: "news",
  version: "1.0.0",
  requires: { ui: "^0.3.0", plugins: { site: "^1.0.0" } },
  locales: { en: { news: "News", latest: "Latest {count}" } },
  extensions: [
    {
      kind: "layout",
      itemType: "newsArticle",
      component: React.lazy(() => import("./article")),
    },
    { kind: "sublayout", path: "/sublayouts/headlines", component: Headlines },
    {
      kind: "slot",
      slot: "header",
      name: "news-search",
      order: 10,
      component: Search,
    },
    { kind: "route", path: "/news/search", component: SearchPage },
    { kind: "nav", id: "news", title: "news", to: "/news" },
    // only for roles whose schema can create items
    {
      kind: "nav",
      id: "news-new",
      parent: "news",
      title: "New",
      to: "/news/new",
      needs: (c) => c.has("mutation.models.Item.create"),
    },
    // replace site's header logo (site must be in requires.plugins)
    {
      kind: "slot",
      slot: "header",
      name: "logo",
      overrides: "site",
      component: Logo,
    },
  ],
});

<BaseManager config={{ plugins: [site, news], locale: "en" }} />;
```

- `<Slot name="header" />` renders a slot's entries; `useNav()` gives the
  nav tree in each plugin's words; `useT("news")` translates (with
  `{count}`, `<key>_one` / `<key>_other` / the language's other plural
  forms are tried first); `useFieldControl("st")` finds a field control.
- `kind: "provider"` (`name`, `order`, a plain component taking
  `children`) wraps the pages inside the router, e.g. a design system's
  theme, tooltip and toast providers; the lowest `order` is outermost.
- Every extension renders in its own error boundary: a throw shows
  `controls.Error` in its place (and calls `onError`), the rest of the page
  stays.
- Refused plugins and dropped extensions are reported to `onProblems`
  (default `console.warn`); the rules are in docs/specifications.md §31.7.
- `needs` only hides; the server is still the authority.

### Plugins loaded at run time

Besides plugin objects, `plugins` takes a function that imports one, or a
URL; `pluginManifests` fetches lists of URLs:

```tsx
<BaseManager
  config={{
    plugins: [
      site, // bundled with the app
      () => import("./news"), // a chunk of the app, loaded at start
      { url: "/plugins/shop/2.0.0/plugin.js", id: "shop" }, // built apart
    ],
    // {"plugins": [{"id": "blog", "version": "1.0.0", "entry": "blog/1.0.0/plugin.js"}]}
    pluginManifests: "/plugins/plugins.json",
    pluginOrigins: ["https://cdn.example"], // besides the page's own
  }}
/>
```

The app shows `controls.Loader` until they are in (`awaitPlugins: false` to
render at once). One that fails, times out or is not the plugin its
manifest names is reported to `onProblems`; the rest load.

Build a plugin with `@parton/ui/vite`: React, the router, React Query,
`graphql` and `@parton/ui` are taken from the app at run time (one React,
one context), so the module carries only the plugin's own code:

```ts
// vite.config.ts of the plugin
import react from "@vitejs/plugin-react";
import { partonPlugin } from "@parton/ui/vite";
export default defineConfig({ plugins: [react(), partonPlugin()] }); // src/plugin.tsx → dist/plugin.js

// src/plugin.tsx: a plugin, or a factory given the host
export default (host) => definePartonPlugin({ id: "shop", version: "2.0.0", extensions: [...] });
```

Serve `dist/` and the manifest as files (e.g. under parton-static's folder).
A module runs with the app's rights: only list origins you trust.

### Testing your components

```tsx
import { WithParton } from "@parton/ui/testing";

render(
  <WithParton
    pages={{ "/": page }}
    user={admin}
    auth
    config={{ plugins: [news] }}
  />,
);
```

`WithParton` serves a fake schema, `getPage` answers (`pages`), the current
user and any other operation (`graphql`) with no network.

### What it exposes

| Export                                                                                              | What                                                                                                                                                                                                                                                                                                         |
| --------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `BaseManager`                                                                                       | config manager + `PartonRouter` (a data router; `basename`) + (optional) `AuthManager` + `PartonRoutes` (plugin routes, else `Page`)                                                                                                                                                                         |
| `PartonUIConfigManager`, `usePartonUIConfig`                                                        | fetches the role's JTD (shows `controls.Loader`, or `controls.Error`), provides the config, the client (`client`), `schemaVersion` and `reloadSchema()`                                                                                                                                                      |
| `Page`, `usePage`                                                                                   | `getPage(uri: <router path>, levels)` → `layouts[page.layout.path]` (with the layout's props); no page or no layout → `controls.F404`                                                                                                                                                                        |
| `Placeholder`                                                                                       | the page's sublayouts for one placeholder name, in `index` order, each with its props, the page's values and `page`                                                                                                                                                                                          |
| `AuthManager`, `useAuth`                                                                            | `user` (from `classMethods.User.getCurrentUser`), `login(username, password)`, `logout()`, `loginWithRedirect(returnTo?)` (OIDC), `logoutWithRedirect()` (POSTs the logout, then goes where the server says: the provider's end-session URL, or `/`); with `to`, a caller who is not signed in is sent there |
| `useQuery`, `useMutation`, `useUpload`                                                              | React Query hooks over the client; documents are fitted to the role's schema first                                                                                                                                                                                                                           |
| `createPartonClient`                                                                                | the data layer without React (`fetchSchema`, `request`, `upload`, `login`, `logout`, `loginUrl`, `logoutUrl`, `forgotPassword`, `resetPassword`)                                                                                                                                                             |
| `cleanDocument`, `cleanVariables`, `JtdMinRoot`, ...                                                | the graphql-jtd 4.0 document types and the cleaner                                                                                                                                                                                                                                                           |
| `getPageQuery`, `normalizePage`, `getCurrentUserQuery`, `getRolesQuery`, `setPasswordMutation`, ... | the documents and result readers the managers use (and the admins' `setPassword`)                                                                                                                                                                                                                            |
| `FileNotFound`, `Loader`, `Empty`, `ErrorControl`                                                   | the configured controls (`controls.F404`, `.Loader`, `.Empty`, `.Error` with `retry`)                                                                                                                                                                                                                        |
| `@parton/ui/tools/build`                                                                            | `buildComponentsFile()`: writes a `React.lazy` map of a components folder (node, at build time)                                                                                                                                                                                                              |

### Pages

parton-items answers `getPage` as JSON: `{id, path, name, type, values,
children, rest?}`. The page's layout and sublayouts are the item's values:

```json
{
  "displayName": "News",
  "layout": { "path": "/layouts/main", "props": { "theme": "light" } },
  "sublayouts": [
    {
      "path": "/sublayouts/text",
      "placeholder": "main",
      "index": 0,
      "props": { "text": "..." }
    }
  ]
}
```

(`layout` may also be just the path.) `normalizePage` turns that into
`{id, name, displayName, webPath, path, type, rest, values, props, layout,
sublayouts, children}`; a TS-parton style answer (layout and sublayouts at
the top) is read the same way. A dynamic item (`values.dynamic: true`)
answers for every path under it, with the rest of the path in `rest`.

### The role's schema

Each role has its own GraphQL schema. The UI fetches the caller's as minified
JSON Type Definition (graphql-jtd 4.0, CBOR or JSON) from `/gqljdt.api`
(which redirects to `/gqljdt.api/<roleHex>`), and before sending a document
drops what the role does not have: fields, arguments, input fields and enum
values, then selections left empty and variables nothing uses. An operation
left with nothing is not sent (its `data` is `{}`). A selection on a JSON
scalar (such as `getPage`) is dropped, so the whole value comes back. After a
login or logout the schema is fetched again (the role decides it) and cached
queries are dropped.

### Requests

| What               | Request                                                                                                                  |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------ |
| schema             | `GET {host}gqljdt.api` (redirect followed)                                                                               |
| queries, mutations | `POST {host}graphql.api`, `content-type: application/json`                                                               |
| uploads            | `POST {host}graphql.api`, `multipart/form-data` (the GraphQL multipart request spec) with `GraphQL-Require-Preflight: 1` |
| local login        | `POST {host}auth.api/login`, `{"username", "password"}` as JSON                                                          |
| logout             | `POST {host}auth.api/logout`, `{}` as JSON (any 2xx / 3xx is success; a redirect is not followed; `GET` is refused)      |
| forgot password    | `POST {host}auth.api/forgot-password`, `{"username"}` as JSON (always `200` for any account)                             |
| reset password     | `POST {host}auth.api/reset-password`, `{"token", "password"}` as JSON (the mailed token)                                 |
| OIDC login         | the browser goes to `{host}auth.api/login?return_to=<path>`                                                              |

`endpoint.options` is added to every request (`credentials: "include"` for a
UI on another origin; the server then needs `CORS_ORIGINS`).

## Build and test

Node 24 or later and pnpm 9 (`corepack enable`, or `npx pnpm@9`). Everything
runs inside this directory.

```sh
pnpm install
pnpm build        # dist/: ES and CJS bundles, declarations; node must load them
pnpm type-check
pnpm lint         # oxlint
pnpm format:check # prettier
pnpm test         # vitest (jsdom): cleaner, client wire, managers, fixtures
```

The fixture tests (`__tests__/fixtures.test.tsx`) run against what parton-rs
served: the `public` and `admin` roles' JTD documents and `getPage` answers
in `__tests__/fixtures`. The live tests (`__tests__/live`) run the data layer
against a real parton-rs server; `examples/parton-server`'s `ui_live` test
starts one on the stack (Postgres, SpiceDB, Temporal) and runs them, and
rewrites the fixtures when `PARTON_UI_FIXTURES` is set (from the repo root):

```sh
CARGO_WRAPPER=/var/tmp/dev-cargo.sh \
PARTON_DOCKER_EXTRA="-v $(command -v node):/usr/local/bin/node:ro -e PARTON_UI_FIXTURES=$PWD/packages/ui/__tests__/fixtures" \
  test-support/spicedb-stack.sh -p parton-server --test ui_live
```

### From another repository

The package is not published. An app depends on it by git, pinned to the
same parton-rs commit as its Cargo `rev`, with the package's folder as the
`path`:

```json
"@parton/ui": "git+https://github.com/Azerothian/parton-rs.git#<rev>&path:/packages/ui"
```

`dist/` is not committed: the package's `prepare` script (`npm run build`)
builds it when pnpm (or npm) installs it from git. For a commit that is not
pushed yet, point the dependency at a local checkout instead (a `link:` to
`packages/ui`, after `pnpm build` there) without committing that.

## Changes from the TS package

- graphql-jtd 4.0 documents (`md` / `def` / `p` roots, one `el` per list
  level, `rq` per level, `em`, interfaces and unions); a 3.x document is
  refused. The cleaner is part of this package now (it was
  `@vostro/clean-gql`, written for 3.x).
- `getPage` sends the router's path as `uri` (parton-rs finds the site from
  the request's host) and `levels` (the old document declared `$level`, an
  argument no server had); the page's layout and sublayouts are read from
  the item's values.
- Default endpoint `/` and `gqljdt.api` (it was `http://localhost/` and
  `graphql.jdt`, which no server served); `authPath` added.
- Queries go to the configured endpoint (the old `useQuery` posted to
  `undefined`), with `content-type: application/json` (the old one sent
  none), cached per role, document and variables (all queries shared one
  key before).
- `AuthManager` navigates with the router (react-router's `redirect()` does
  nothing outside a loader), and has `login` / `logout`.
- `resetPasswordMutation` (it wrote a password into `UserAuth.token`) is
  gone: admins use `setPasswordMutation` (parton-auth-local's `setPassword`,
  a system workflow that stores an argon2id hash), users the mailed
  forgot / reset flow (`client.forgotPassword`, `client.resetPassword`).
- `graphql-request`, `graphql-tag`, `@vostro/clean-gql` and
  `@azerothian/jtd-types` are no longer dependencies.
