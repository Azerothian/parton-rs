import React from "react";
import { describe, expect, it, vi } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import { useLocation } from "react-router";
import { WithParton, mockServer } from "../src/testing";
import { definePartonPlugin } from "../src/plugins/registry";
import Placeholder from "../src/controls/placeholder";
import Slot from "../src/controls/slot";
import { usePage } from "../src/managers/page";
import { AuthManager, useAuth } from "../src/managers/auth";
import { useFieldControl, useNav, useT } from "../src/plugins/hooks";
import type { Problem } from "../src/plugins/types";

function Main() {
  const { page } = usePage();
  return (
    <div data-testid="layout">
      <h1>{page?.displayName}</h1>
      <Slot name="header" />
      <Placeholder name="main" />
    </div>
  );
}

function Text(props: { text: string }) {
  return <p>{props.text}</p>;
}

function Boom(): React.ReactNode {
  throw new Error("kaboom");
}

const page = (over: Record<string, unknown> = {}) => ({
  id: 1,
  path: "/",
  name: "root",
  type: "folder",
  values: {
    displayName: "Home",
    sublayouts: [
      {
        path: "/sublayouts/text",
        placeholder: "main",
        index: 0,
        props: { text: "one" },
      },
      { path: "/sublayouts/boom", placeholder: "main", index: 1 },
      { path: "/sublayouts/none", placeholder: "main", index: 2 },
      {
        path: "/sublayouts/text",
        placeholder: "main",
        index: 3,
        props: { text: "four" },
      },
    ],
  },
  children: [],
  ...over,
});

const site = definePartonPlugin({
  id: "site",
  version: "1.0.0",
  locales: { en: { home: "Home page", hello: "Hello {who}" } },
  extensions: [
    // no `values.layout`: chosen by the item's type
    { kind: "layout", itemType: "folder", component: Main },
    { kind: "sublayout", path: "/sublayouts/text", component: Text },
    { kind: "sublayout", path: "/sublayouts/boom", component: Boom },
    {
      kind: "slot",
      slot: "header",
      name: "greeting",
      component: () => {
        const t = useT("site");
        return <b>{t("hello", { who: "you" })}</b>;
      },
    },
    {
      kind: "slot",
      slot: "header",
      name: "admin",
      needs: (c) => c.user?.role?.name === "admin",
      component: () => <b>admin tools</b>,
    },
    {
      kind: "route",
      path: "/login",
      component: () => <form aria-label="login" />,
    },
    { kind: "nav", id: "home", title: "home", to: "/", order: 1 },
    { kind: "nav", id: "news", title: "News", to: "/news", order: 2 },
    {
      kind: "nav",
      id: "latest",
      title: "Latest",
      to: "/news/latest",
      parent: "news",
    },
    {
      kind: "nav",
      id: "admin",
      title: "Admin",
      to: "/admin",
      needs: (c) => c.has("mutation.models"),
    },
  ],
});

describe("plugins, rendered", () => {
  it("renders the layout by item type, plugin sublayouts and slots; one failure stays in its place", async () => {
    const onError = vi.fn();
    const problems: Problem[] = [];
    render(
      <WithParton
        pages={{ "/": page() }}
        config={{
          plugins: [site],
          controls: {
            Error: ({ error }) => <i role="alert">{error.message}</i>,
          },
          onError,
          onProblems: (p) => problems.push(...p),
        }}
      />,
    );
    await screen.findByText("Home");
    expect(screen.getByText("one")).toBeInTheDocument();
    expect(screen.getByText("four")).toBeInTheDocument();
    expect(screen.getByRole("alert")).toHaveTextContent("kaboom");
    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({ message: "kaboom" }),
      expect.objectContaining({
        plugin: "site",
        extension: "sublayout:site//sublayouts/boom",
      }),
    );
    expect(screen.getByText("Hello you")).toBeInTheDocument();
    // anonymous: the admin slot entry is gated out
    expect(screen.queryByText("admin tools")).toBeNull();
    await waitFor(() =>
      expect(problems.map((p) => p.message)).toContain(
        "no sublayout component for /sublayouts/none; skipped",
      ),
    );
  });

  it("shows gated entries to a user they hold for", async () => {
    render(
      <WithParton
        auth
        pages={{ "/": page() }}
        user={{ id: "1", userName: "root", role: { name: "admin" } }}
        config={{ plugins: [site], onError: () => {} }}
      />,
    );
    await screen.findByText("admin tools");
  });

  it("serves a plugin route beside the CMS pages", async () => {
    const server = mockServer({ pages: { "/": page() } });
    render(
      <WithParton server={server} path="/login" config={{ plugins: [site] }} />,
    );
    await screen.findByRole("form", { name: "login" });
    expect(server.requests.some((r) => /getPage/.test(r.query))).toBe(false);
  });

  it("gives the nav as a tree, in the plugin's words, gated", async () => {
    let nav: ReturnType<typeof useNav> = [];
    function Probe() {
      nav = useNav();
      return null;
    }
    render(
      <WithParton config={{ plugins: [site] }}>
        <Probe />
      </WithParton>,
    );
    await waitFor(() => expect(nav).toHaveLength(2));
    expect(nav.map((n) => n.title)).toEqual(["Home page", "News"]);
    expect(nav[1]!.children.map((n) => n.to)).toEqual(["/news/latest"]);
  });

  it("looks up field controls", async () => {
    const Input = () => null;
    let found: unknown;
    function Probe() {
      found = useFieldControl("st")?.component;
      return null;
    }
    render(
      <WithParton
        config={{
          plugins: [
            definePartonPlugin({
              id: "forms",
              version: "1.0.0",
              extensions: [
                { kind: "field-control", control: "st", component: Input },
              ],
            }),
          ],
        }}
      >
        <Probe />
      </WithParton>,
    );
    await waitFor(() => expect(found).toBe(Input));
  });

  it("nests the providers by order around the pages; one that throws is left out", async () => {
    const Tag = React.createContext<string[]>([]);
    const provider =
      (name: string) =>
      ({ children }: { children?: React.ReactNode }) => {
        const outer = React.useContext(Tag);
        return <Tag.Provider value={[...outer, name]}>{children}</Tag.Provider>;
      };
    function Broken(): React.ReactNode {
      throw new Error("provider failed");
    }
    function Probe() {
      return <p>{React.useContext(Tag).join(">")}</p>;
    }
    const onError = vi.fn();
    render(
      <WithParton
        config={{
          onError,
          plugins: [
            definePartonPlugin({
              id: "kit",
              version: "1.0.0",
              extensions: [
                {
                  kind: "provider",
                  name: "toast",
                  order: 2,
                  component: provider("toast"),
                },
                {
                  kind: "provider",
                  name: "theme",
                  order: 1,
                  component: provider("theme"),
                },
                {
                  kind: "provider",
                  name: "broken",
                  order: 3,
                  component: Broken,
                },
              ],
            }),
          ],
        }}
      >
        <Probe />
      </WithParton>,
    );
    await screen.findByText("theme>toast");
    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({ message: "provider failed" }),
      expect.objectContaining({ extension: "provider:kit/broken" }),
    );
  });

  it("renders the Empty and Error controls with their props", async () => {
    const { Empty, ErrorControl } = await import("../src/index");
    const retry = vi.fn();
    render(
      <WithParton
        config={{
          controls: {
            Empty: (p: Record<string, unknown>) => (
              <p>none of {String(p.what)}</p>
            ),
            Error: (p: { error: Error; retry?: () => void }) => (
              <button onClick={p.retry}>{p.error.message}</button>
            ),
          },
        }}
      >
        <Empty what="notes" />
        <ErrorControl error={new Error("down")} retry={retry} />
      </WithParton>,
    );
    await screen.findByText("none of notes");
    screen.getByText("down").click();
    expect(retry).toHaveBeenCalled();
  });

  it("a page whose layout throws shows the error control, not a blank app", async () => {
    render(
      <WithParton
        pages={{
          "/": page({ type: "x", values: { layout: "/layouts/boom" } }),
        }}
        config={{ layouts: { "/layouts/boom": Boom }, onError: () => {} }}
      />,
    );
    await screen.findByText("Error! kaboom");
  });

  it("a failed page query uses controls.Error and the app's words", async () => {
    render(
      <WithParton
        server={failingGraphql()}
        config={{ locales: { en: { parton: { error: "Oops: {message}" } } } }}
      />,
    );
    await screen.findByText(/^Oops: /);
  });

  it("the app's words replace the package's own", () => {
    render(
      <WithParton
        config={{ locales: { en: { parton: { loading: "Hang on" } } } }}
      />,
    );
    expect(screen.getByText("Hang on")).toBeInTheDocument();
  });
});

describe("AuthManager", () => {
  function Probe() {
    const l = useLocation();
    const { error } = useAuth();
    return <i data-path={l.pathname} data-error={error ? "yes" : "no"} />;
  }

  it("does not take a failed current-user query as anonymous", async () => {
    const { container } = render(
      <WithParton server={failingGraphql()} path="/private">
        <AuthManager to="/login">
          <Probe />
        </AuthManager>
      </WithParton>,
    );
    await waitFor(() =>
      expect(container.querySelector("[data-error]")).toHaveAttribute(
        "data-error",
        "yes",
      ),
    );
    expect(container.querySelector("[data-path]")).toHaveAttribute(
      "data-path",
      "/private",
    );
  });

  it("shows the loader until the user is known", () => {
    render(
      <WithParton graphql={() => ({})}>
        <AuthManager>
          <Probe />
        </AuthManager>
      </WithParton>,
    );
    expect(screen.getByText("Loading")).toBeInTheDocument();
  });
});

/** Serves the schema; every GraphQL request fails with a 500. */
function failingGraphql() {
  const server = mockServer();
  return {
    ...server,
    fetch: (async (input, init) =>
      String(input).includes("/graphql.api")
        ? new Response("down", { status: 500 })
        : server.fetch(input, init)) as typeof fetch,
  };
}
