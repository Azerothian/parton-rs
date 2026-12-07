/**
 * `@parton/ui/testing`: render a plugin's or an app's components against a
 * fake parton server, with no network. Test-runner agnostic.
 */
import React from "react";
import { PartonRouter } from "./managers/base";
import { QueryClient } from "@tanstack/react-query";
import PartonUIConfigManager, {
  type PartonUIConfigInput,
} from "./managers/config";
import { AuthManager } from "./managers/auth";
import PartonRoutes from "./managers/routes";
import PartonProviders from "./controls/providers";
import type { JtdMinRoot } from "./jtd";
import type { CurrentUser } from "./logic/user";

/** A GraphQL request the fake server got. */
export interface MockRequest {
  query: string;
  operationName?: string;
  variables: Record<string, unknown>;
}

export interface MockServerOptions {
  /** the role's schema (default: one with `getPage` and `getCurrentUser`) */
  schema?: JtdMinRoot;
  /** `getPage` answers by path (`rest` and children as the server would give them); others answer `null` */
  pages?: Record<string, unknown>;
  /** the signed-in user (`getCurrentUser`); none: anonymous */
  user?: CurrentUser;
  /** JSON answered at these paths for a `GET` (e.g. a plugin manifest) */
  files?: Record<string, unknown>;
  /** answers any other operation: its `data` (or throw for a GraphQL error) */
  graphql?: (req: MockRequest) => unknown;
}

export interface MockServer {
  fetch: typeof fetch;
  /** every request, in order */
  calls: { url: string; init: RequestInit }[];
  /** the GraphQL requests, in order */
  requests: MockRequest[];
}

/** A schema with `getPage` and `classMethods.User.getCurrentUser`. */
export const mockSchema: JtdMinRoot = {
  md: { query: "RootQuery" },
  def: {
    QueryClassMethods: {
      md: { n: "QueryClassMethods" },
      p: { User: { ref: "UserQueryClassMethods" } },
    },
    UserQueryClassMethods: {
      md: { n: "UserQueryClassMethods" },
      p: { getCurrentUser: { ref: "User" } },
    },
    User: {
      md: { n: "User" },
      p: {
        id: { t: "st", md: { id: true }, rq: true },
        userName: { t: "st", rq: true },
        firstName: { t: "st" },
        lastName: { t: "st" },
        email: { t: "st" },
        disabled: { t: "b" },
      },
    },
  },
  p: {
    RootQuery: {
      md: { n: "RootQuery", re: true },
      p: {
        getPage: {
          t: "u",
          args: { uri: { t: "st", rq: true }, levels: { t: "i32" } },
        },
        classMethods: { ref: "QueryClassMethods" },
      },
    },
  },
};

const json = (v: unknown, status = 200) =>
  new Response(JSON.stringify(v), {
    status,
    headers: { "content-type": "application/json" },
  });

/**
 * A `fetch` that answers `/gqljdt.api` (as JSON), `getPage`,
 * `getCurrentUser` and `graphql` for the rest, at the default endpoint.
 */
export function mockServer(options: MockServerOptions = {}): MockServer {
  const calls: MockServer["calls"] = [];
  const requests: MockRequest[] = [];
  const schema = options.schema ?? mockSchema;
  const f: typeof fetch = async (input, init = {}) => {
    const url = String(input instanceof Request ? input.url : input);
    calls.push({ url, init });
    const path = url.replace(/^[a-z]+:\/\/[^/]+/, "");
    if (path.startsWith("/gqljdt.api")) return json(schema);
    if (
      (init.method ?? "GET") === "GET" &&
      options.files &&
      path in options.files
    ) {
      return json(options.files[path]);
    }
    if (path === "/graphql.api" && init.method === "POST") {
      const req = JSON.parse(String(init.body)) as MockRequest;
      req.variables ??= {};
      requests.push(req);
      if (/\bgetPage\s*\(/.test(req.query)) {
        const uri = String(req.variables.uri ?? "/");
        return json({ data: { getPage: options.pages?.[uri] ?? null } });
      }
      if (/\bgetCurrentUser\b/.test(req.query)) {
        return json({
          data: {
            classMethods: { User: { getCurrentUser: options.user ?? null } },
          },
        });
      }
      try {
        return json({ data: options.graphql?.(req) ?? null });
      } catch (e) {
        return json({
          data: null,
          errors: [{ message: e instanceof Error ? e.message : String(e) }],
        });
      }
    }
    return new Response("not found", { status: 404 });
  };
  return { fetch: f, calls, requests };
}

export interface WithPartonProps extends MockServerOptions {
  config?: PartonUIConfigInput;
  /** the router's starting path (default `/`) */
  path?: string;
  /** a server of your own (default: `mockServer` of these props) */
  server?: MockServer;
  /** wrap in an `AuthManager` */
  auth?: boolean;
  /** what to render (default: `PartonRoutes`, the routes and the page) */
  children?: React.ReactNode;
}

/**
 * The providers an app gets (config, the schema, React Query, a memory data
 * router, optionally auth) around `children`, served by a fake server. Each
 * render gets its own QueryClient with retries off.
 */
export function WithParton(props: WithPartonProps) {
  const [server] = React.useState(() => props.server ?? mockServer(props));
  const [queryClient] = React.useState(
    () =>
      new QueryClient({
        defaultOptions: {
          queries: { retry: false },
          mutations: { retry: false },
        },
      }),
  );
  const body = (
    <PartonProviders>{props.children ?? <PartonRoutes />}</PartonProviders>
  );
  return (
    <PartonUIConfigManager
      config={{ locale: "en", ...props.config }}
      fetch={server.fetch}
      queryClient={queryClient}
    >
      <PartonRouter initialPath={props.path ?? "/"}>
        {props.auth ? <AuthManager>{body}</AuthManager> : body}
      </PartonRouter>
    </PartonUIConfigManager>
  );
}
