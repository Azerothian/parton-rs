/**
 * The data layer against a running parton-rs server.
 *
 * Run by examples/parton-server's `ui_live` test (under
 * test-support/spicedb-stack.sh), which starts the server with a test login
 * (`x-test-user: <id>`) and a site whose pages name a layout and
 * sublayouts, then runs `pnpm test:live` with:
 *
 * - `PARTON_URL`: the server (`http://127.0.0.1:<port>`)
 * - `PARTON_ADMIN_USER`: a user id in the `admin` role
 * - `PARTON_LOCAL_USER`, `PARTON_LOCAL_PASSWORD` (optional): a user with a
 *   local password (parton-auth-local), in the `admin` role
 * - `PARTON_UI_FIXTURES` (optional): a directory to write what the server
 *   answered to (the fixtures the contract tests use)
 *
 * Skipped without `PARTON_URL`.
 */
import { describe, expect, it } from "vitest";
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createPartonClient, PartonLoginError } from "../../src/client";
import { getPageQuery, getPageQueryResult } from "../../src/logic/page";
import {
  getCurrentUserQuery,
  getCurrentUserResult,
  getRolesQuery,
  getRolesResult,
} from "../../src/logic/user";
import { gql } from "../../src/gql";
import { named, type JtdMinRoot } from "../../src/jtd";

const url = process.env.PARTON_URL;
const admin = process.env.PARTON_ADMIN_USER ?? "9";
const fixtures = process.env.PARTON_UI_FIXTURES;
const localUser = process.env.PARTON_LOCAL_USER;
const localPassword = process.env.PARTON_LOCAL_PASSWORD;

function save(name: string, body: Uint8Array | string) {
  if (!fixtures) return;
  mkdirSync(fixtures, { recursive: true });
  writeFileSync(join(fixtures, name), body);
}

/** A fetch that records what was sent, and saves raw answers when asked. */
function recorder(headers: Record<string, string> = {}) {
  const sent: { url: string; init: RequestInit }[] = [];
  const f: typeof fetch = async (input, init) => {
    const u = String(input);
    const h = new Headers(init?.headers);
    Object.entries(headers).forEach(([k, v]) => h.set(k, v));
    sent.push({ url: u, init: { ...init, headers: h } });
    return fetch(u, { ...init, headers: h });
  };
  return { fetch: f, sent };
}

/**
 * A fetch that keeps the session cookie, as a browser would (node's fetch
 * has no cookie jar).
 */
function cookieJar() {
  const jar = new Map<string, string>();
  const sent: { url: string; init: RequestInit }[] = [];
  const f: typeof fetch = async (input, init) => {
    const u = String(input);
    const h = new Headers(init?.headers);
    if (jar.size) {
      h.set("cookie", [...jar].map(([k, v]) => `${k}=${v}`).join("; "));
    }
    sent.push({ url: u, init: { ...init, headers: h } });
    const res = await fetch(u, { ...init, headers: h });
    for (const c of res.headers.getSetCookie()) {
      const [pair, ...attrs] = c.split(";");
      const eq = pair.indexOf("=");
      const name = pair.slice(0, eq).trim();
      const value = pair.slice(eq + 1).trim();
      const gone = attrs.some((a) => /^\s*max-age=0\s*$/i.test(a));
      if (gone || !value) jar.delete(name);
      else jar.set(name, value);
    }
    return res;
  };
  return { fetch: f, sent, jar };
}

function client(user?: string) {
  const r = recorder(user ? { "x-test-user": user } : {});
  return { c: createPartonClient({ host: `${url}/` }, r.fetch), sent: r.sent };
}

describe.skipIf(!url)("against parton-rs", () => {
  it("serves each caller its role's graphql-jtd 4.0 document", async () => {
    // the raw answer: /gqljdt.api redirects to the caller's /gqljdt.api/<roleHex>
    const anonRaw = await fetch(`${url}/gqljdt.api`, { redirect: "manual" });
    expect([302, 303, 307]).toContain(anonRaw.status);
    expect(anonRaw.headers.get("location")).toMatch(
      /^\/gqljdt\.api\/[0-9a-f]+$/,
    );
    const doc = await fetch(`${url}${anonRaw.headers.get("location")}`);
    expect(doc.headers.get("content-type")).toBe("application/cbor");
    save("jtd.public.cbor", new Uint8Array(await doc.arrayBuffer()));
    const adminDoc = await fetch(`${url}/gqljdt.api`, {
      headers: { "x-test-user": admin },
    });
    save("jtd.admin.cbor", new Uint8Array(await adminDoc.arrayBuffer()));

    const anon = await client().c.fetchSchema();
    const root = anon.md.query as string;
    expect(root).toBeTruthy();
    expect(anon.p[root]?.p?.getPage?.args?.uri).toMatchObject({ rq: true });
    expect(anon.p[root]?.p?.getPage?.args?.levels).toBeTruthy();
    // the public role reads sites, not users
    const models = anon.p[root]?.p?.models;
    const qm = models ? anon.def[named(models).ref as string] : undefined;
    expect(qm?.p?.Site).toBeTruthy();
    expect(qm?.p?.User).toBeUndefined();

    const adm = await client(admin).c.fetchSchema();
    const am = adm.def[named(adm.p[root]!.p!.models!).ref as string];
    expect(am?.p?.User).toBeTruthy();
    expect(am?.p?.Role).toBeTruthy();
    // both have a mutation root (parton-items' moveItem); only the admin
    // writes models
    const mm = adm.p[adm.md.mutation as string]?.p?.models;
    expect(mm && adm.def[named(mm).ref as string]?.p?.Config).toBeTruthy();
    expect(anon.p[anon.md.mutation as string]?.p?.models).toBeUndefined();
  });

  it("loads pages through getPage", async () => {
    // the admin reads the whole site
    const { c, sent } = client(admin);
    const schema = await c.fetchSchema();
    const answer = await c.request(getPageQuery, schema, {
      uri: "/",
      levels: 1,
    });
    save("page.root.json", JSON.stringify(answer, null, 2));
    // a JSON scalar: the document's selection set was dropped
    const post = sent.find((s) => s.init.method === "POST")!;
    expect(new Headers(post.init.headers).get("content-type")).toBe(
      "application/json",
    );
    const body = JSON.parse(String(post.init.body)) as {
      query: string;
      variables: unknown;
    };
    expect(body.query).not.toMatch(/layout\s*{/);
    expect(body.variables).toEqual({ uri: "/", levels: 1 });

    const page = getPageQueryResult({ data: answer }, "/")!;
    expect(page.name).toBe("root");
    expect(page.displayName).toBe("Home");
    expect(page.webPath).toBe("/");
    expect(page.layout).toEqual({
      path: "/layouts/main",
      props: { theme: "light" },
    });
    expect(page.sublayouts.map((s) => s.path)).toEqual([
      "/sublayouts/title",
      "/sublayouts/text",
    ]);
    expect(page.sublayouts[1].props).toEqual({ text: "Home body" });
    expect(page.children.map((p) => p.name)).toEqual(["news", "shop", "admin"]);
    const adminPage = getPageQueryResult({
      data: await c.request(getPageQuery, schema, { uri: "/admin" }),
    });
    expect(adminPage?.displayName).toBe("Admin");
    expect(adminPage?.layout?.path).toBe("/layouts/main");
    expect(adminPage?.sublayouts).toEqual([]);

    // anonymous: /news and /shop only
    const anon = client().c;
    const pub = await anon.fetchSchema();
    const news = getPageQueryResult(
      {
        data: await anon.request(getPageQuery, pub, {
          uri: "/news",
          levels: 1,
        }),
      },
      "/news",
    )!;
    expect(news.displayName).toBe("News");
    expect(news.children.map((p) => p.name)).toEqual(["first"]);
    expect(news.children[0].displayName).toBe("First");
    expect(news.children[0].webPath).toBe("/news/first");

    const shopAnswer = await anon.request(getPageQuery, pub, {
      uri: "/shop/p/42",
    });
    save("page.dynamic.json", JSON.stringify(shopAnswer, null, 2));
    const shop = getPageQueryResult({ data: shopAnswer }, "/shop/p/42")!;
    expect(shop.name).toBe("shop");
    expect(shop.rest).toBe("p/42");
    expect(shop.layout?.path).toBe("/layouts/shop");
    expect(shop.webPath).toBe("/shop/p/42");

    for (const uri of ["/", "/admin", "/nothing"]) {
      const none = await anon.request(getPageQuery, pub, { uri });
      expect(getPageQueryResult({ data: none })).toBeUndefined();
    }
  });

  it("asks only for what the caller's role has", async () => {
    // anonymous: no Role model, so nothing is sent for the roles; every
    // role has classMethods.User.getCurrentUser, null for anonymous
    const { c, sent } = client();
    const schema = await c.fetchSchema();
    const before = sent.length;
    expect(
      getRolesResult({ data: await c.request(getRolesQuery, schema) }),
    ).toEqual([]);
    expect(sent.length).toBe(before);
    const anonUser = await c.request<{
      classMethods?: { User?: { getCurrentUser?: unknown } };
    }>(getCurrentUserQuery, schema);
    expect(sent.length).toBe(before + 1);
    expect(anonUser.classMethods?.User?.getCurrentUser).toBeNull();
    expect(getCurrentUserResult({ data: anonUser })).toBeUndefined();

    // the admin reads roles
    const a = client(admin).c;
    const as = await a.fetchSchema();
    const roles = getRolesResult({ data: await a.request(getRolesQuery, as) });
    expect(roles.map((r) => r.name).sort()).toEqual(["admin", "public"]);

    // classMethods.User.getCurrentUser: the caller, with its role here
    const user = getCurrentUserResult({
      data: await a.request(getCurrentUserQuery, as),
    });
    expect(String(user?.id)).toBe(admin);
    expect(user?.userName).toBe("root");
    expect(user?.role?.name).toBe("admin");
  });

  it.skipIf(!localUser || !localPassword)(
    "logs in locally, then sees the user and the user's role's schema",
    async () => {
      const jar = cookieJar();
      const c = createPartonClient({ host: `${url}/` }, jar.fetch);
      const anon = await c.fetchSchema();
      const root = anon.md.query as string;
      const modelsOf = (s: typeof anon) =>
        s.def[named(s.p[s.md.query as string]!.p!.models!).ref as string];
      expect(modelsOf(anon)?.p?.User).toBeUndefined();
      expect(anon.p[root]?.p?.classMethods).toBeTruthy();
      expect(
        getCurrentUserResult({
          data: await c.request(getCurrentUserQuery, anon),
        }),
      ).toBeUndefined();

      // a wrong password: the same answer as any failure, no session
      const bad = await c
        .login(localUser!, "not the password")
        .catch((e: unknown) => e);
      expect(bad).toBeInstanceOf(PartonLoginError);
      expect((bad as Error).message).toBe("Invalid username or password");

      const who = await c.login(localUser!, localPassword!);
      expect(who).toMatchObject({
        userName: localUser,
        firstName: "Lo",
        lastName: "Cal",
        email: "local@example.test",
        disabled: false,
        role: { name: "admin" },
      });
      expect(jar.jar.size).toBe(1);

      // the schema reloads to the user's role (AuthManager's reloadSchema)
      const mine = await c.fetchSchema();
      expect(modelsOf(mine)?.p?.User).toBeTruthy();
      const me = getCurrentUserResult({
        data: await c.request(getCurrentUserQuery, mine),
      });
      expect(me).toMatchObject({
        id: who.id,
        userName: localUser,
        email: "local@example.test",
        role: { name: "admin" },
      });

      // logout ends the session: anonymous again
      const kept = [...jar.jar];
      await c.logout();
      const after = await c.fetchSchema();
      expect(modelsOf(after)?.p?.User).toBeUndefined();
      expect(
        getCurrentUserResult({
          data: await c.request(getCurrentUserQuery, after),
        }),
      ).toBeUndefined();
      // and the old cookie no longer works (flushed from the store)
      const replay = await fetch(`${url}/gqljdt.api`, {
        redirect: "manual",
        headers: { cookie: kept.map(([k, v]) => `${k}=${v}`).join("; ") },
      });
      expect(replay.headers.get("location")).toBe(
        (await fetch(`${url}/gqljdt.api`, { redirect: "manual" })).headers.get(
          "location",
        ),
      );
    },
  );

  it("uploads as multipart with the preflight header", async () => {
    const { c, sent } = client(admin);
    const schema = await c.fetchSchema();
    const upload = gql`
      mutation upload($file: GQLTUpload) {
        models {
          Config(createCsv: $file) {
            kind
          }
        }
      }
    `;
    const answer = await c.upload<{
      models: { Config: { kind: string }[] };
    }>(upload, schema, {}, [
      {
        path: "variables.file",
        file: new Blob(["kind,config\nui-live,{}\n"], { type: "text/csv" }),
        name: "configs.csv",
      },
    ]);
    expect(answer.models.Config.map((x) => x.kind)).toEqual(["ui-live"]);
    const post = sent[sent.length - 1];
    expect(
      new Headers(post.init.headers).get("graphql-require-preflight"),
    ).toBe("1");
    expect(post.init.body).toBeInstanceOf(FormData);
  });

  it("is refused what a cross-site page could send", async () => {
    // the server's half of the rule the client follows
    const plain = await fetch(`${url}/graphql.api`, {
      method: "POST",
      headers: { "content-type": "text/plain" },
      body: JSON.stringify({ query: "{ __typename }" }),
    });
    expect(plain.status).toBe(415);
    const form = new FormData();
    form.append("operations", JSON.stringify({ query: "{ __typename }" }));
    form.append("map", "{}");
    const noPreflight = await fetch(`${url}/graphql.api`, {
      method: "POST",
      body: form,
    });
    expect(noPreflight.status).toBe(400);
  });

  it("reports GraphQL errors", async () => {
    const { c } = client();
    const schema: JtdMinRoot = await c.fetchSchema();
    // an argument the schema has, with a value it refuses
    await expect(
      c.request(
        gql`
          query bad($u: String!) {
            getPage(uri: $u)
          }
        `,
        schema,
        {},
      ),
    ).rejects.toThrow();
  });
});
