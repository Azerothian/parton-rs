/**
 * What the client sends and how it reads the answers: the wire parton-rs
 * serves (docs/specifications.md, packages/ui section).
 */
import { describe, expect, it } from "vitest";
import { CborEncoder } from "@jsonjoy.com/json-pack/lib/cbor/CborEncoder";
import {
  createPartonClient,
  decodeJtd,
  PartonLoginError,
  PartonRequestError,
} from "../src/client";
import { getPageQuery } from "../src/logic/page";
import { getCurrentUserQuery } from "../src/logic/user";
import { gql } from "../src/gql";
import type { JtdMinRoot } from "../src/jtd";

const schema: JtdMinRoot = {
  md: { query: "RootQuery", mutation: "Mutation" },
  def: {
    MutationModels: {
      md: { n: "MutationModels" },
      p: {
        Config: {
          el: { ref: "Config", rq: true },
          args: { createCsv: { t: "u" } },
        },
      },
    },
    Config: { md: { n: "Config" }, p: { kind: { t: "st", rq: true } } },
  },
  p: {
    RootQuery: {
      md: { n: "RootQuery", re: true },
      p: {
        getPage: {
          t: "u",
          args: { uri: { t: "st", rq: true }, levels: { t: "i32" } },
        },
      },
    },
    Mutation: {
      md: { n: "Mutation", re: true },
      p: { models: { ref: "MutationModels" } },
    },
  },
};

type Call = { url: string; init: RequestInit };

function mock(respond: (c: Call) => Response) {
  const calls: Call[] = [];
  const f: typeof fetch = (input, init) => {
    const c = { url: String(input), init: init ?? {} };
    calls.push(c);
    return Promise.resolve(respond(c));
  };
  return { f, calls };
}

const json = (v: unknown, status = 200) =>
  new Response(JSON.stringify(v), {
    status,
    headers: { "content-type": "application/json" },
  });

const header = (c: Call, name: string) => new Headers(c.init.headers).get(name);

describe("fetchSchema", () => {
  it("GETs /gqljdt.api and decodes CBOR", async () => {
    const body = new CborEncoder().encode(schema);
    const { f, calls } = mock(
      () =>
        new Response(body as BodyInit, {
          headers: { "content-type": "application/cbor" },
        }),
    );
    const got = await createPartonClient({}, f).fetchSchema();
    expect(calls[0].url).toBe("/gqljdt.api");
    expect(calls[0].init.method).toBe("GET");
    expect(got).toEqual(schema);
  });

  it("decodes the JSON form (GqljdtSlice::json) too", () => {
    const bytes = new TextEncoder().encode(JSON.stringify(schema));
    expect(decodeJtd("application/json", bytes)).toEqual(schema);
  });

  it("refuses what is not a schema (the anonymous redirect to `/` serves HTML)", () => {
    expect(() =>
      decodeJtd("text/html", new TextEncoder().encode("<html>")),
    ).toThrow(PartonRequestError);
    // graphql-jtd 3 documents are refused
    expect(() =>
      decodeJtd(
        "application/json",
        new TextEncoder().encode(JSON.stringify({ def: {}, p: {} })),
      ),
    ).toThrow(/graphql-jtd 4/);
  });

  it("joins a host given with or without a trailing slash", async () => {
    for (const host of ["https://api.example", "https://api.example/"]) {
      const { f, calls } = mock(() =>
        json({ md: { query: "Q" }, def: {}, p: {} }),
      );
      await createPartonClient({ host }, f).fetchSchema();
      expect(calls[0].url).toBe("https://api.example/gqljdt.api");
    }
  });
});

describe("request", () => {
  it("POSTs JSON to /graphql.api (parton refuses other bodies with 415)", async () => {
    const { f, calls } = mock(() => json({ data: { getPage: null } }));
    const c = createPartonClient(
      { options: { credentials: "include", headers: { "x-app": "1" } } },
      f,
    );
    const data = await c.request(getPageQuery, schema, {
      uri: "/news",
      levels: 2,
      other: true,
    });
    expect(data).toEqual({ getPage: null });
    const [call] = calls;
    expect(call.url).toBe("/graphql.api");
    expect(call.init.method).toBe("POST");
    expect(call.init.credentials).toBe("include");
    expect(header(call, "content-type")).toBe("application/json");
    expect(header(call, "x-app")).toBe("1");
    const body = JSON.parse(String(call.init.body)) as Record<string, unknown>;
    expect(body.operationName).toBe("getPage");
    expect(body.variables).toEqual({ uri: "/news", levels: 2 });
    expect(String(body.query).replace(/\s+/g, " ")).toBe(
      "query getPage($uri: String!, $levels: Int) { getPage(uri: $uri, levels: $levels) }",
    );
  });

  it("does not send an operation the role cannot run", async () => {
    const { f, calls } = mock(() => json({ data: {} }));
    const data = await createPartonClient({}, f).request(
      getCurrentUserQuery,
      schema,
    );
    expect(data).toEqual({});
    expect(calls).toHaveLength(0);
  });

  it("throws GraphQL errors, with the partial data", async () => {
    const { f } = mock(() =>
      json({
        data: { getPage: null },
        errors: [{ message: "getPage failed" }],
      }),
    );
    const err = await createPartonClient({}, f)
      .request(getPageQuery, schema, { uri: "/" })
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(PartonRequestError);
    expect((err as PartonRequestError).message).toBe("getPage failed");
    expect((err as PartonRequestError).data).toEqual({ getPage: null });
  });

  it("throws refusals (403 No GraphQL schema for this caller.)", async () => {
    const { f } = mock(() =>
      json(
        { errors: [{ message: "No GraphQL schema for this caller." }] },
        403,
      ),
    );
    await expect(
      createPartonClient({}, f).request(getPageQuery, schema, { uri: "/" }),
    ).rejects.toMatchObject({ status: 403 });
  });
});

describe("upload", () => {
  it("sends the multipart request spec with GraphQL-Require-Preflight", async () => {
    const { f, calls } = mock(() =>
      json({ data: { models: { Config: [{ kind: "a" }] } } }),
    );
    const doc = gql`
      mutation up($f: GQLTUpload) {
        models {
          Config(createCsv: $f) {
            kind
          }
        }
      }
    `;
    const data = await createPartonClient({}, f).upload(doc, schema, {}, [
      { path: "variables.f", file: new Blob(["kind\na\n"]), name: "c.csv" },
    ]);
    expect(data).toEqual({ models: { Config: [{ kind: "a" }] } });
    const [call] = calls;
    expect(call.url).toBe("/graphql.api");
    expect(header(call, "graphql-require-preflight")).toBe("1");
    // the browser sets the multipart boundary
    expect(header(call, "content-type")).toBeNull();
    const form = call.init.body as FormData;
    expect(JSON.parse(form.get("operations") as string)).toMatchObject({
      variables: { f: null },
      operationName: "up",
    });
    expect(JSON.parse(form.get("map") as string)).toEqual({
      "0": ["variables.f"],
    });
    expect(form.get("0")).toBeInstanceOf(Blob);
  });
});

describe("login and logout (/auth.api)", () => {
  it("POSTs JSON {username, password} to /auth.api/login", async () => {
    const user = {
      id: 9,
      userName: "root",
      firstName: "Root",
      lastName: null,
      email: "root@example",
      disabled: false,
      role: { id: 1, name: "admin" },
    };
    const { f, calls } = mock(() => json(user));
    const got = await createPartonClient({}, f).login("root", "pw");
    expect(got).toEqual(user);
    const [call] = calls;
    expect(call.url).toBe("/auth.api/login");
    expect(call.init.method).toBe("POST");
    expect(header(call, "content-type")).toBe("application/json");
    expect(JSON.parse(String(call.init.body))).toEqual({
      username: "root",
      password: "pw",
    });
  });

  it("does not pass on why a login failed", async () => {
    const { f } = mock(() => json({ error: "user disabled in table x" }, 401));
    const err = await createPartonClient({}, f)
      .login("root", "bad")
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(PartonLoginError);
    expect((err as Error).message).toBe("Invalid username or password");
  });

  it("POSTs JSON to /auth.api/logout without following its redirect", async () => {
    const { f, calls } = mock(
      () => new Response(null, { status: 303, headers: { location: "/" } }),
    );
    expect(await createPartonClient({}, f).logout()).toBeUndefined();
    expect(calls[0].url).toBe("/auth.api/logout");
    expect(calls[0].init.method).toBe("POST");
    expect(header(calls[0], "content-type")).toBe("application/json");
    expect(calls[0].init.redirect).toBe("manual");
  });

  it("answers where to go after logout when the server says", async () => {
    const { f } = mock(() =>
      json({ redirect: "https://idp.example/logout?client_id=app" }),
    );
    expect(await createPartonClient({}, f).logout()).toBe(
      "https://idp.example/logout?client_id=app",
    );
  });

  it("throws when logout is refused", async () => {
    const { f } = mock(() => json({ error: "no" }, 415));
    const err = await createPartonClient({}, f)
      .logout()
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(PartonRequestError);
  });

  it("POSTs forgot-password and reset-password as JSON", async () => {
    const { f, calls } = mock(() => json({ ok: true }));
    const c = createPartonClient({}, f);
    await c.forgotPassword("root");
    await c.resetPassword("tok", "a long new password");
    expect(calls.map((x) => x.url)).toEqual([
      "/auth.api/forgot-password",
      "/auth.api/reset-password",
    ]);
    expect(calls.every((x) => x.init.method === "POST")).toBe(true);
    expect(header(calls[1], "content-type")).toBe("application/json");
    expect(JSON.parse(String(calls[0].init.body))).toEqual({
      username: "root",
    });
    expect(JSON.parse(String(calls[1].init.body))).toEqual({
      token: "tok",
      password: "a long new password",
    });
  });

  it("passes on the reset route's own message", async () => {
    const { f } = mock(() =>
      json({ error: "The reset link is invalid or has expired" }, 400),
    );
    const err = await createPartonClient({}, f)
      .resetPassword("old", "a long new password")
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(PartonRequestError);
    expect((err as Error).message).toBe(
      "The reset link is invalid or has expired",
    );
  });

  it("builds the OIDC login URL with an on-site return_to", () => {
    const c = createPartonClient({ host: "https://api.example/" });
    expect(c.loginUrl("/news?a=1")).toBe(
      "https://api.example/auth.api/login?return_to=%2Fnews%3Fa%3D1",
    );
    expect(c.logoutUrl()).toBe("https://api.example/auth.api/logout");
  });
});
