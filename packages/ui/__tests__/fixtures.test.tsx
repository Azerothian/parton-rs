/**
 * Contract tests on what parton-rs actually served: the fixtures in
 * __tests__/fixtures were written by the live test (examples/parton-server
 * `ui_live` with `PARTON_UI_FIXTURES`): the `public` (anonymous) and `admin`
 * roles' graphql-jtd 4.0 documents from `/gqljdt.api` (CBOR), and
 * `getPage` answers from `/graphql.api`. Regenerate them after a change to
 * parton-gqljdt, gqlize's schema or parton-items' page shape.
 */
import { describe, expect, it } from "vitest";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { print } from "graphql";
import { render, screen } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { decodeJtd } from "../src/client";
import { cleanDocument } from "../src/jtd";
import { getPageQuery, getPageQueryResult } from "../src/logic/page";
import { getCurrentUserQuery, getRolesQuery } from "../src/logic/user";
import { gql } from "../src/gql";
import PartonUIConfigManager from "../src/managers/config";
import Page, { usePage } from "../src/managers/page";
import Placeholder from "../src/controls/placeholder";

const dir = join(__dirname, "fixtures");
const cbor = (name: string) =>
  decodeJtd("application/cbor", new Uint8Array(readFileSync(join(dir, name))));
const page = (name: string) =>
  JSON.parse(readFileSync(join(dir, name), "utf-8")) as { getPage: unknown };

const pub = cbor("jtd.public.cbor");
const admin = cbor("jtd.admin.cbor");
const compact = (s: string) => s.replace(/\s+/g, " ").trim();

describe("the roles' documents", () => {
  it("are graphql-jtd 4.0 minified roots", () => {
    for (const d of [pub, admin]) {
      expect(d.md).toEqual({ query: "RootQuery", mutation: "Mutation" });
      expect(d.p.RootQuery.md).toEqual({ n: "RootQuery", re: true });
      expect(d.p.RootQuery.p?.getPage).toEqual({
        t: "u",
        args: { uri: { t: "st", rq: true }, levels: { t: "i32" } },
      });
    }
  });

  it("fit getPage to a plain JSON field", () => {
    const { doc } = cleanDocument(getPageQuery, pub);
    expect(compact(print(doc))).toBe(
      "query getPage($uri: String!, $levels: Int) { getPage(uri: $uri, levels: $levels) }",
    );
  });

  it("keep the roles query for the admin only", () => {
    expect(cleanDocument(getRolesQuery, pub).operations[0].empty).toBe(true);
    expect(compact(print(cleanDocument(getRolesQuery, admin).doc))).toBe(
      "query getRoles { models { Role { edges { node { id name } } } } }",
    );
  });

  it("keep classMethods.User.getCurrentUser for every role", () => {
    // every role's schema has it (null for anonymous), whole
    const whole =
      "query getCurrentUserQuery { classMethods { User { getCurrentUser { id userName firstName lastName email disabled role { id name } } } } }";
    expect(compact(print(cleanDocument(getCurrentUserQuery, pub).doc))).toBe(
      whole,
    );
    expect(compact(print(cleanDocument(getCurrentUserQuery, admin).doc))).toBe(
      whole,
    );
  });

  it("fit a gqlize list query with filters to the admin's schema", () => {
    const users = gql`
      query users($where: GQLTQueryUserWhere, $first: Int) {
        models {
          User(where: $where, first: $first) {
            total
            pageInfo {
              hasNextPage
              endCursor
            }
            edges {
              node {
                id
                userName
                role {
                  name
                }
              }
            }
          }
        }
      }
    `;
    const { doc, operations } = cleanDocument(users, admin);
    expect(compact(print(doc))).toContain("User(where: $where, first: $first)");
    expect(compact(print(doc))).toContain("role { name }");
    expect(Object.keys(operations[0].variableTypes)).toEqual([
      "where",
      "first",
    ]);
    // the public role reads no users: nothing is sent
    expect(cleanDocument(users, pub).operations[0].empty).toBe(true);
  });
});

describe("getPage answers", () => {
  it("normalise parton-items' page (layout and sublayouts from the values)", () => {
    const root = getPageQueryResult({ data: page("page.root.json") }, "/")!;
    expect(root).toMatchObject({
      id: 1,
      name: "root",
      path: "/",
      type: "folder",
      displayName: "Home",
      webPath: "/",
      layout: { path: "/layouts/main", props: { theme: "light" } },
    });
    expect(root.sublayouts).toEqual([
      { path: "/sublayouts/title", placeholder: "main", index: 0, props: {} },
      {
        path: "/sublayouts/text",
        placeholder: "main",
        index: 1,
        props: { text: "Home body" },
      },
    ]);
    expect(root.children.map((c) => [c.name, c.webPath])).toEqual([
      ["news", "/news"],
      ["shop", "/shop"],
      ["admin", "/admin"],
    ]);
  });

  it("normalise a dynamic page (layout as a path, `rest`)", () => {
    const shop = getPageQueryResult(
      { data: page("page.dynamic.json") },
      "/shop/p/42",
    )!;
    expect(shop).toMatchObject({
      name: "shop",
      rest: "p/42",
      webPath: "/shop/p/42",
      layout: { path: "/layouts/shop", props: {} },
    });
  });

  it("render through Page and Placeholder", async () => {
    function Main() {
      const { page: p } = usePage();
      return (
        <section>
          <h1>{p?.displayName}</h1>
          <Placeholder name="main" />
        </section>
      );
    }
    const Title = (props: { displayName: string }) => (
      <h2>{props.displayName}</h2>
    );
    const Text = (props: { text: string }) => <p>{props.text}</p>;
    // the fixture is the answer's `data`
    const f: typeof fetch = async (input) =>
      String(input) === "/gqljdt.api"
        ? new Response(
            new Uint8Array(readFileSync(join(dir, "jtd.public.cbor"))),
            { headers: { "content-type": "application/cbor" } },
          )
        : new Response(JSON.stringify({ data: page("page.root.json") }), {
            headers: { "content-type": "application/json" },
          });
    render(
      <PartonUIConfigManager
        fetch={f}
        config={{
          layouts: { "/layouts/main": Main },
          sublayouts: { "/sublayouts/title": Title, "/sublayouts/text": Text },
        }}
      >
        <MemoryRouter initialEntries={["/"]}>
          <Page />
        </MemoryRouter>
      </PartonUIConfigManager>,
    );
    await screen.findByText("Home body");
    expect(screen.getByRole("heading", { level: 1 })).toHaveTextContent("Home");
    expect(screen.getByRole("heading", { level: 2 })).toHaveTextContent("Home");
  });
});
