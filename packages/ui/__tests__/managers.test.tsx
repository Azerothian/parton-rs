import { describe, expect, it } from "vitest";
import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { CborEncoder } from "@jsonjoy.com/json-pack/lib/cbor/CborEncoder";
import PartonUIConfigManager from "../src/managers/config";
import Page, { usePage } from "../src/managers/page";
import { AuthManager, useAuth } from "../src/managers/auth";
import Placeholder from "../src/controls/placeholder";
import type { JtdMinRoot } from "../src/jtd";

const schemaFor = (withUser: boolean): JtdMinRoot => ({
  md: { query: "RootQuery" },
  def: withUser
    ? {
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
          },
        },
      }
    : {},
  p: {
    RootQuery: {
      md: { n: "RootQuery", re: true },
      p: {
        getPage: {
          t: "u",
          args: { uri: { t: "st", rq: true }, levels: { t: "i32" } },
        },
        ...(withUser ? { classMethods: { ref: "QueryClassMethods" } } : {}),
      },
    },
  },
});

/** A page as parton-items answers it: layout and sublayouts in the values. */
const home = {
  id: 1,
  path: "/",
  name: "root",
  type: "folder",
  values: {
    displayName: "Home",
    greeting: "hi",
    layout: { path: "/layouts/main", props: { theme: "light" } },
    sublayouts: [
      {
        path: "/sublayouts/text",
        placeholder: "main",
        index: 1,
        props: { text: "second" },
      },
      {
        path: "/sublayouts/text",
        placeholder: "main",
        index: 0,
        props: { text: "first" },
      },
      {
        path: "/sublayouts/text",
        placeholder: "side",
        props: { text: "aside" },
      },
    ],
  },
  children: [],
};

function Main(props: { theme?: string }) {
  const { page } = usePage();
  return (
    <div data-testid="layout" data-theme={props.theme}>
      <h1>{page?.displayName}</h1>
      <main>
        <Placeholder name="main" />
      </main>
    </div>
  );
}

function Text(props: { text: string; greeting: string }) {
  return (
    <p>
      {props.text}/{props.greeting}
    </p>
  );
}

type Handler = (url: string, init: RequestInit) => Response | undefined;

function server(handler: Handler) {
  const calls: { url: string; init: RequestInit }[] = [];
  const f: typeof fetch = (input, init = {}) => {
    const url = String(input);
    calls.push({ url, init });
    const r = handler(url, init);
    return Promise.resolve(r ?? new Response("not found", { status: 404 }));
  };
  return { f, calls };
}

const cbor = (v: unknown) =>
  new Response(new CborEncoder().encode(v) as BodyInit, {
    headers: { "content-type": "application/cbor" },
  });
const json = (v: unknown) =>
  new Response(JSON.stringify(v), {
    headers: { "content-type": "application/json" },
  });

const config = {
  layouts: { "/layouts/main": Main },
  sublayouts: { "/sublayouts/text": Text },
};

describe("PartonUIConfigManager and Page", () => {
  it("loads the role's schema, then renders the page's layout and sublayouts", async () => {
    const { f, calls } = server((url, init) => {
      if (url === "/gqljdt.api") return cbor(schemaFor(false));
      if (url === "/graphql.api" && init.method === "POST") {
        const body = JSON.parse(String(init.body)) as {
          variables: { uri: string };
        };
        return json({
          data: { getPage: body.variables.uri === "/" ? home : null },
        });
      }
      return undefined;
    });
    render(
      <PartonUIConfigManager config={config} fetch={f}>
        <MemoryRouter initialEntries={["/"]}>
          <Page />
        </MemoryRouter>
      </PartonUIConfigManager>,
    );
    expect(screen.getByText("Loading")).toBeInTheDocument();
    await screen.findByText("Home");
    expect(screen.getByTestId("layout")).toHaveAttribute("data-theme", "light");
    // index order, page values merged in, only the `main` placeholder
    const texts = screen.getAllByText(/\/hi$/).map((e) => e.textContent);
    expect(texts).toEqual(["first/hi", "second/hi"]);
    expect(document.title).toBe("Home");
    // getPage asks for the router's path (the server takes the site from the host)
    const post = calls.find((c) => c.url === "/graphql.api")!;
    expect(JSON.parse(String(post.init.body)).variables).toEqual({
      uri: "/",
      levels: 1,
    });
  });

  it("renders the 404 control for a path with no page", async () => {
    const { f } = server((url) => {
      if (url === "/gqljdt.api") return cbor(schemaFor(false));
      if (url === "/graphql.api") return json({ data: { getPage: null } });
      return undefined;
    });
    render(
      <PartonUIConfigManager config={config} fetch={f}>
        <MemoryRouter initialEntries={["/missing"]}>
          <Page />
        </MemoryRouter>
      </PartonUIConfigManager>,
    );
    await screen.findByText("404: Not Found");
  });

  it("shows the error control when the schema cannot be loaded", async () => {
    const { f } = server(
      () =>
        new Response("<html>", { headers: { "content-type": "text/html" } }),
    );
    render(
      <PartonUIConfigManager config={config} fetch={f}>
        {"never"}
      </PartonUIConfigManager>,
    );
    await screen.findByText(/^Error! No schema for this caller/);
  });
});

describe("AuthManager", () => {
  function Who() {
    const { user, login, logout } = useAuth();
    return (
      <div>
        <span data-testid="who">{user ? user.userName : "anonymous"}</span>
        <button onClick={() => void login("root", "pw")}>login</button>
        <button onClick={() => void logout()}>logout</button>
      </div>
    );
  }

  it("logs in, reloads the role's schema, and sees the user", async () => {
    let signedIn = false;
    const { f, calls } = server((url, init) => {
      if (url === "/gqljdt.api") return cbor(schemaFor(signedIn));
      if (url === "/auth.api/login" && init.method === "POST") {
        signedIn = true;
        return json({
          id: 9,
          userName: "root",
          role: { id: 1, name: "admin" },
        });
      }
      if (url === "/auth.api/logout") {
        signedIn = false;
        return new Response(null, { status: 303, headers: { location: "/" } });
      }
      if (url === "/graphql.api") {
        return json({
          data: signedIn
            ? {
                classMethods: {
                  User: { getCurrentUser: { id: "9", userName: "root" } },
                },
              }
            : {},
        });
      }
      return undefined;
    });
    render(
      <PartonUIConfigManager config={config} fetch={f}>
        <MemoryRouter>
          <AuthManager>
            <Who />
          </AuthManager>
        </MemoryRouter>
      </PartonUIConfigManager>,
    );
    // a schema without getCurrentUser (a server that does not serve it):
    // nothing is asked, the caller is anonymous
    await waitFor(() =>
      expect(screen.getByTestId("who")).toHaveTextContent("anonymous"),
    );
    expect(calls.filter((c) => c.url === "/graphql.api")).toHaveLength(0);

    await act(async () => {
      fireEvent.click(screen.getByText("login"));
    });
    await waitFor(() =>
      expect(screen.getByTestId("who")).toHaveTextContent("root"),
    );
    expect(calls.filter((c) => c.url === "/gqljdt.api")).toHaveLength(2);

    await act(async () => {
      fireEvent.click(screen.getByText("logout"));
    });
    await waitFor(() =>
      expect(screen.getByTestId("who")).toHaveTextContent("anonymous"),
    );
    expect(calls.filter((c) => c.url === "/gqljdt.api")).toHaveLength(3);
  });

  it("sends a caller who is not signed in to `to`", async () => {
    const { f } = server((url) =>
      url === "/gqljdt.api"
        ? cbor(schemaFor(true))
        : json({ data: { classMethods: { User: { getCurrentUser: null } } } }),
    );
    const { container } = render(
      <PartonUIConfigManager config={config} fetch={f}>
        <MemoryRouter initialEntries={["/private"]}>
          <AuthManager to="/login">
            <LocationProbe />
          </AuthManager>
        </MemoryRouter>
      </PartonUIConfigManager>,
    );
    await waitFor(() =>
      expect(container.querySelector("[data-path]")).toHaveAttribute(
        "data-path",
        "/login",
      ),
    );
  });
});

function LocationProbe() {
  const l = useLocation();
  return <i data-path={l.pathname} />;
}
