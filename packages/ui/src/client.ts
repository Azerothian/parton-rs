/**
 * The data layer, without React: the role's schema, GraphQL requests, file
 * uploads and login / logout, against a parton-rs server.
 *
 * | What | Request |
 * | --- | --- |
 * | the role's schema | `GET {host}{jdtPath}` (`/gqljdt.api`, redirected to `/gqljdt.api/<roleHex>`), CBOR or JSON |
 * | queries, mutations | `POST {host}{path}` (`/graphql.api`), `content-type: application/json` |
 * | uploads | `POST {host}{path}`, `multipart/form-data` with `GraphQL-Require-Preflight: 1` |
 * | local login | `POST {host}{authPath}/login`, JSON `{username, password}` |
 * | logout | `POST {host}{authPath}/logout`, JSON `{}` (`GET` is refused: no other site can log a user out) |
 * | forgot password | `POST {host}{authPath}/forgot-password`, JSON `{username}` |
 * | reset password | `POST {host}{authPath}/reset-password`, JSON `{token, password}` |
 * | OIDC login | the browser goes to `{host}{authPath}/login?return_to=<path>` |
 */
import type { DocumentNode } from "graphql";
import { CborDecoder } from "@jsonjoy.com/json-pack/lib/cbor/CborDecoder.js";
import { printDoc } from "./gql";
import {
  cleanDocument,
  cleanVariables,
  isJtdMinRoot,
  type CleanedDocument,
  type JtdMinRoot,
} from "./jtd";

export interface PartonEndpoint {
  /** where the server is: `/` (same origin, the default) or `https://host/` */
  host: string;
  /** GraphQL, under `host` (default `graphql.api`) */
  path: string;
  /** the role's JTD, under `host` (default `gqljdt.api`) */
  jdtPath: string;
  /** login and logout, under `host` (default `auth.api`) */
  authPath: string;
  /**
   * Added to every request: `credentials` (`include` when the UI is on
   * another origin than the server), extra `headers`.
   */
  options?: RequestInit;
}

export const endpointDefaults: PartonEndpoint = {
  host: "/",
  path: "graphql.api",
  jdtPath: "gqljdt.api",
  authPath: "auth.api",
};

/** A GraphQL error answer (`{"errors": [...]}`), or a refused request. */
export class PartonRequestError extends Error {
  readonly status: number;
  readonly errors: { message: string; [key: string]: unknown }[];
  readonly data: unknown;
  constructor(
    message: string,
    status: number,
    errors: { message: string }[] = [],
    data?: unknown,
  ) {
    super(message);
    this.name = "PartonRequestError";
    this.status = status;
    this.errors = errors;
    this.data = data;
  }
}

/** Login refused (`401`) or failed; the server never says why. */
export class PartonLoginError extends Error {
  readonly status: number;
  constructor(status: number) {
    super(status === 401 ? "Invalid username or password" : "Login failed");
    this.name = "PartonLoginError";
    this.status = status;
  }
}

/** What `POST /auth.api/login` answers (the TS auth-local shape). */
export interface LoginUser {
  id: string | number;
  userName: string;
  firstName?: string | null;
  lastName?: string | null;
  email?: string | null;
  disabled?: boolean;
  role?: { id: string | number; name: string } | null;
  [key: string]: unknown;
}

/** One file for {@link PartonClient.upload}: where it goes in the variables. */
export interface UploadFile {
  /** a dotted path into the variables, e.g. `variables.file` or `variables.files.0` */
  path: string;
  file: Blob;
  name?: string;
}

function join(host: string, path: string) {
  if (/^[a-z]+:\/\//i.test(path)) return path;
  const h = host.endsWith("/") ? host : `${host}/`;
  return `${h}${path.replace(/^\//, "")}`;
}

function headersOf(init?: HeadersInit): Record<string, string> {
  const out: Record<string, string> = {};
  if (!init) return out;
  new Headers(init).forEach((v, k) => {
    out[k] = v;
  });
  return out;
}

/** Decodes a JTD document by its content type (CBOR by default, as parton-gqljdt serves). */
export function decodeJtd(contentType: string | null, body: Uint8Array) {
  const ct = (contentType ?? "").toLowerCase();
  let doc: unknown;
  if (ct.includes("json")) {
    doc = JSON.parse(new TextDecoder().decode(body));
  } else if (ct.includes("cbor")) {
    doc = new CborDecoder().decode(body);
  } else {
    throw new PartonRequestError(
      `No schema for this caller (got ${contentType ?? "no content type"})`,
      0,
    );
  }
  if (!isJtdMinRoot(doc)) {
    throw new PartonRequestError("Not a graphql-jtd 4 document", 0);
  }
  return doc;
}

export interface PartonClient {
  readonly endpoint: PartonEndpoint;
  /** The caller's role's schema (follows the redirect to `/gqljdt.api/<roleHex>`). */
  fetchSchema(): Promise<JtdMinRoot>;
  /** Fits `doc` to `schema` (cached on the document per schema). */
  prepare(doc: DocumentNode, schema: JtdMinRoot): CleanedDocument;
  /** Runs one operation; GraphQL errors are thrown as {@link PartonRequestError}. */
  request<T = unknown>(
    doc: DocumentNode,
    schema: JtdMinRoot,
    variables?: Record<string, unknown>,
    operationName?: string,
    signal?: AbortSignal,
  ): Promise<T>;
  /** Runs one operation with files (GraphQL multipart request spec). */
  upload<T = unknown>(
    doc: DocumentNode,
    schema: JtdMinRoot,
    variables: Record<string, unknown>,
    files: UploadFile[],
    operationName?: string,
  ): Promise<T>;
  /** Local login (parton-auth-local); keeps the session cookie. */
  login(username: string, password: string): Promise<LoginUser>;
  /**
   * Ends the session (`POST /auth.api/logout` as JSON; a redirect answer is
   * not followed, and any 2xx or 3xx is success). Resolves to where the
   * browser should go next when the server says (`{"redirect": url}`: `/`,
   * or the OIDC provider's end-session URL), else `undefined`.
   */
  logout(): Promise<string | undefined>;
  /** Where the browser goes for an OIDC login. */
  loginUrl(returnTo?: string): string;
  /**
   * The logout endpoint. It takes only a JSON `POST` ({@link logout}): a
   * link or a navigation to it does not log out.
   */
  logoutUrl(): string;
  /**
   * Asks for a reset mail (`POST /auth.api/forgot-password`, a user name or
   * email). The server answers the same whether or not the account exists;
   * only a refused request (rate limit, no reset configured) throws.
   */
  forgotPassword(username: string): Promise<void>;
  /**
   * Sets a new password with the mailed token (`POST
   * /auth.api/reset-password`). Throws a `PartonRequestError` with the
   * server's message (a password rule, or an invalid / expired link).
   */
  resetPassword(token: string, password: string): Promise<void>;
}

const prepared = new WeakMap<
  DocumentNode,
  WeakMap<JtdMinRoot, CleanedDocument>
>();

export function createPartonClient(
  endpoint: Partial<PartonEndpoint> = {},
  fetchImpl?: typeof fetch,
): PartonClient {
  const ep: PartonEndpoint = { ...endpointDefaults, ...endpoint };
  const graphqlUrl = join(ep.host, ep.path);
  const jdtUrl = join(ep.host, ep.jdtPath);
  const authBaseUrl = join(ep.host, ep.authPath);
  const baseHeaders = headersOf(ep.options?.headers);
  const gqlHeaders: Record<string, string> = {
    ...baseHeaders,
    "content-type": "application/json",
    accept: "application/graphql-response+json, application/json",
  };
  const uploadHeaders: Record<string, string> = {
    ...baseHeaders,
    "graphql-require-preflight": "1",
    accept: "application/graphql-response+json, application/json",
  };
  const jdtHeaders: Record<string, string> = {
    ...baseHeaders,
    accept: "application/cbor, application/json",
  };
  const authJsonHeaders: Record<string, string> = {
    ...baseHeaders,
    "content-type": "application/json",
    accept: "application/json",
  };
  const doFetch = (input: string, init: RequestInit) =>
    (fetchImpl ?? globalThis.fetch)(input, init);
  const initWith = (
    headers: Record<string, string>,
    extra: RequestInit,
  ): RequestInit => ({
    ...ep.options,
    ...extra,
    headers,
  });

  function prepare(doc: DocumentNode, schema: JtdMinRoot) {
    let bySchema = prepared.get(doc);
    if (!bySchema) {
      bySchema = new WeakMap();
      prepared.set(doc, bySchema);
    }
    let c = bySchema.get(schema);
    if (!c) {
      c = cleanDocument(doc, schema);
      bySchema.set(schema, c);
    }
    return c;
  }

  function pick(c: CleanedDocument, operationName?: string) {
    const op = operationName
      ? c.operations.find((o) => o.name === operationName)
      : c.operations[0];
    if (!op) {
      throw new PartonRequestError(
        operationName
          ? `No operation named ${operationName}`
          : "No operation in the document",
        0,
      );
    }
    return op;
  }

  async function answer<T>(res: Response): Promise<T> {
    let body: { data?: unknown; errors?: { message: string }[] } | undefined;
    try {
      body = (await res.json()) as typeof body;
    } catch {
      body = undefined;
    }
    if (body?.errors?.length) {
      throw new PartonRequestError(
        body.errors.map((e) => e.message).join("; "),
        res.status,
        body.errors,
        body.data,
      );
    }
    if (!res.ok || !body) {
      throw new PartonRequestError(
        `GraphQL request failed: ${res.status}`,
        res.status,
      );
    }
    return (body.data ?? {}) as T;
  }

  /** A JSON POST to an `/auth.api` route; a non-2xx throws its `error`. */
  async function authPost(route: string, body: Record<string, string>) {
    const res = await doFetch(
      `${authBaseUrl}/${route}`,
      initWith(authJsonHeaders, {
        method: "POST",
        body: JSON.stringify(body),
      }),
    );
    if (res.ok) return;
    let message = `Request failed: ${res.status}`;
    try {
      const err = ((await res.json()) as { error?: unknown }).error;
      if (typeof err === "string" && err) message = err;
    } catch {
      // not JSON: keep the status
    }
    throw new PartonRequestError(message, res.status);
  }

  return {
    endpoint: ep,
    prepare,
    async fetchSchema() {
      const res = await doFetch(
        jdtUrl,
        initWith(jdtHeaders, { method: "GET" }),
      );
      if (!res.ok) {
        throw new PartonRequestError(
          `No schema for this caller: ${res.status}`,
          res.status,
        );
      }
      return decodeJtd(
        res.headers.get("content-type"),
        new Uint8Array(await res.arrayBuffer()),
      );
    },
    async request<T>(
      doc: DocumentNode,
      schema: JtdMinRoot,
      variables?: Record<string, unknown>,
      operationName?: string,
      signal?: AbortSignal,
    ) {
      const c = prepare(doc, schema);
      const op = pick(c, operationName);
      if (op.empty) return {} as T;
      const res = await doFetch(
        graphqlUrl,
        initWith(gqlHeaders, {
          method: "POST",
          ...(signal ? { signal } : {}),
          body: JSON.stringify({
            query: printDoc(c.doc),
            variables: cleanVariables(op, schema, variables),
            ...(op.name ? { operationName: op.name } : {}),
          }),
        }),
      );
      return answer<T>(res);
    },
    async upload<T>(
      doc: DocumentNode,
      schema: JtdMinRoot,
      variables: Record<string, unknown>,
      files: UploadFile[],
      operationName?: string,
    ) {
      const c = prepare(doc, schema);
      const op = pick(c, operationName);
      if (op.empty) return {} as T;
      const vars = cleanVariables(op, schema, variables);
      const map: Record<string, string[]> = {};
      const form = new FormData();
      files.forEach((f, i) => {
        // the file's place in the variables is `null` (the spec)
        const path = f.path.replace(/^variables\./, "").split(".");
        let at = vars as Record<string, unknown>;
        for (let p = 0; p < path.length - 1; p++) {
          at[path[p]] ??= /^\d+$/.test(path[p + 1]) ? [] : {};
          at = at[path[p]] as Record<string, unknown>;
        }
        at[path[path.length - 1]] = null;
        map[String(i)] = [`variables.${path.join(".")}`];
      });
      form.append(
        "operations",
        JSON.stringify({
          query: printDoc(c.doc),
          variables: vars,
          ...(op.name ? { operationName: op.name } : {}),
        }),
      );
      form.append("map", JSON.stringify(map));
      files.forEach((f, i) => form.append(String(i), f.file, f.name));
      // parton refuses a multipart POST without a preflight header: a page
      // on another site can send a form, but not this header
      const res = await doFetch(
        graphqlUrl,
        initWith(uploadHeaders, {
          method: "POST",
          body: form,
        }),
      );
      return answer<T>(res);
    },
    async login(username: string, password: string) {
      const res = await doFetch(
        `${authBaseUrl}/login`,
        initWith(authJsonHeaders, {
          method: "POST",
          body: JSON.stringify({ username, password }),
        }),
      );
      if (!res.ok) throw new PartonLoginError(res.status);
      try {
        return (await res.json()) as LoginUser;
      } catch {
        throw new PartonLoginError(res.status);
      }
    },
    async logout() {
      const res = await doFetch(
        `${authBaseUrl}/logout`,
        initWith(authJsonHeaders, {
          method: "POST",
          body: "{}",
          redirect: "manual",
        }),
      );
      // a redirect (to `/` or the provider) is an answer too; it is not
      // followed
      if (res.type !== "opaqueredirect" && res.status >= 400) {
        throw new PartonRequestError(
          `Logout failed: ${res.status}`,
          res.status,
        );
      }
      if (!res.ok) return undefined;
      try {
        const to = ((await res.json()) as { redirect?: unknown }).redirect;
        return typeof to === "string" && to ? to : undefined;
      } catch {
        return undefined;
      }
    },
    loginUrl(returnTo?: string) {
      const url = `${authBaseUrl}/login`;
      return returnTo
        ? `${url}?return_to=${encodeURIComponent(returnTo)}`
        : url;
    },
    logoutUrl() {
      return `${authBaseUrl}/logout`;
    },
    async forgotPassword(username: string) {
      await authPost("forgot-password", { username });
    },
    async resetPassword(token: string, password: string) {
      await authPost("reset-password", { token, password });
    },
  };
}
