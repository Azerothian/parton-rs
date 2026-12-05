import { describe, expect, it } from "vitest";
import { print } from "graphql";
import { gql } from "../src/gql";
import {
  cleanDocument,
  cleanVariables,
  isJtdMinRoot,
  type JtdMinRoot,
} from "../src/jtd";

/**
 * A small graphql-jtd 4.0 document in the shape parton-gqljdt serves:
 * `md` names the roots, `p` holds the root types, `def` the rest; lists are
 * one `el` per level, `rq` marks non-null at each level, enums are `em`,
 * interfaces carry `md.if` / `md.im`, unions `d` / `mp`.
 */
const schema: JtdMinRoot = {
  md: { query: "RootQuery", mutation: "Mutation" },
  p: {
    RootQuery: {
      md: { n: "RootQuery", re: true },
      p: {
        models: { ref: "QueryModels" },
        getPage: {
          t: "u",
          args: { uri: { t: "st", rq: true }, levels: { t: "i32" } },
        },
        search: {
          el: { ref: "SearchResult", rq: true },
          args: { kinds: { el: { el: { ref: "Kind" } } } },
        },
      },
    },
    Mutation: {
      md: { n: "Mutation", re: true },
      p: {
        models: { ref: "MutationModels" },
      },
    },
  },
  def: {
    QueryModels: {
      md: { n: "QueryModels" },
      p: {
        Site: {
          ref: "SiteConnection",
          args: { where: { ref: "SiteWhere" }, first: { t: "i32" } },
        },
      },
    },
    MutationModels: {
      md: { n: "MutationModels" },
      p: {
        Site: {
          el: { ref: "Site", rq: true },
          args: { create: { el: { ref: "SiteRequiredInput", rq: true } } },
        },
      },
    },
    SiteConnection: {
      md: { n: "SiteConnection" },
      p: {
        total: { t: "i32" },
        edges: { el: { ref: "SiteEdge" } },
      },
    },
    SiteEdge: { md: { n: "SiteEdge" }, p: { node: { ref: "Site" } } },
    Site: {
      md: { n: "Site", im: [] },
      p: {
        id: { t: "st", md: { id: true }, rq: true },
        name: { t: "st", rq: true },
        kind: { ref: "Kind" },
      },
    },
    SiteWhere: {
      md: { n: "SiteWhere" },
      p: { name: { ref: "StringOps" }, kind: { ref: "Kind" } },
    },
    StringOps: { md: { n: "StringOps" }, p: { eq: { t: "st" } } },
    SiteRequiredInput: {
      md: { n: "SiteRequiredInput" },
      p: { name: { t: "st", rq: true }, kind: { ref: "Kind" } },
    },
    Kind: { md: { n: "Kind" }, em: ["main", "other"] },
    Named: {
      md: { n: "Named", if: true, im: ["Site"] },
      p: { name: { t: "st" } },
    },
    SearchResult: {
      md: { n: "SearchResult", un: true },
      d: "__typename",
      mp: { Site: { ref: "Site" } },
    },
  },
};

const compact = (s: string) => s.replace(/\s+/g, " ").trim();

describe("graphql-jtd 4.0 documents", () => {
  it("recognises the root shape", () => {
    expect(isJtdMinRoot(schema)).toBe(true);
    expect(isJtdMinRoot({})).toBe(false);
    // graphql-jtd 3 put the roots under `p` with no `md`
    expect(isJtdMinRoot({ def: {}, p: {} })).toBe(false);
  });
});

describe("cleanDocument", () => {
  it("drops fields, arguments and input fields the role does not have", () => {
    const doc = gql`
      query sites($where: SiteWhere, $n: Int, $gone: String) {
        models {
          Site(where: $where, first: $n, secret: $gone) {
            total
            hidden
            edges {
              node {
                id
                name
                email
              }
            }
          }
          User {
            edges {
              node {
                id
              }
            }
          }
        }
      }
    `;
    const { doc: out, operations } = cleanDocument(doc, schema);
    expect(compact(print(out))).toBe(
      compact(`query sites($where: SiteWhere, $n: Int) {
        models { Site(where: $where, first: $n) { total edges { node { id name } } } }
      }`),
    );
    expect(operations).toEqual([
      {
        name: "sites",
        operation: "query",
        empty: false,
        variableTypes: { where: { ref: "SiteWhere" }, n: { t: "i32" } },
      },
    ]);
  });

  it("drops the selection set of a JSON scalar (getPage)", () => {
    const { doc } = cleanDocument(
      gql`
        query getPage($uri: String!, $levels: Int) {
          getPage(uri: $uri, levels: $levels) {
            id
            layout {
              path
            }
          }
        }
      `,
      schema,
    );
    expect(compact(print(doc))).toBe(
      compact(
        "query getPage($uri: String!, $levels: Int) { getPage(uri: $uri, levels: $levels) }",
      ),
    );
  });

  it("marks an operation with nothing left as empty", () => {
    const { doc, operations } = cleanDocument(
      gql`
        query me {
          classMethods {
            User {
              getCurrentUser {
                id
              }
            }
          }
        }
      `,
      schema,
    );
    expect(operations[0].empty).toBe(true);
    expect(doc.definitions).toEqual([]);
  });

  it("follows refs inside lists, unions, inline fragments and fragments", () => {
    const { doc, operations } = cleanDocument(
      gql`
        query find($kinds: [[Kind]]) {
          search(kinds: $kinds) {
            __typename
            ... on Site {
              ...site
              gone
            }
            ... on User {
              id
            }
          }
        }
        fragment site on Site {
          id
          kind
          missing
        }
        fragment unused on Site {
          id
        }
      `,
      schema,
    );
    expect(compact(print(doc))).toBe(
      compact(`query find($kinds: [[Kind]]) {
        search(kinds: $kinds) { __typename ... on Site { ...site } }
      }
      fragment site on Site { id kind }`),
    );
    expect(operations[0].variableTypes).toEqual({
      kinds: { el: { el: { ref: "Kind" } } },
    });
  });

  it("cleans inline input objects and enum literals", () => {
    const { doc } = cleanDocument(
      gql`
        mutation {
          models {
            Site(
              create: [
                { name: "a", kind: main, owner: 1 }
                { name: "b", kind: nope }
              ]
            ) {
              id
            }
          }
        }
      `,
      schema,
    );
    expect(compact(print(doc))).toBe(
      compact(`mutation {
        models { Site(create: [{name: "a", kind: main}, {name: "b"}]) { id } }
      }`),
    );
  });
});

describe("cleanVariables", () => {
  it("fits values to the declared types", () => {
    const { operations } = cleanDocument(
      gql`
        mutation add($input: [SiteRequiredInput!], $where: SiteWhere) {
          models {
            Site(create: $input) {
              id
            }
          }
        }
      `,
      schema,
    );
    // $where is not used: dropped from the operation and the variables
    expect(Object.keys(operations[0].variableTypes)).toEqual(["input"]);
    expect(
      cleanVariables(operations[0], schema, {
        input: [
          { name: "a", kind: "main", extra: true },
          { name: "b", kind: "bogus" },
        ],
        where: { name: { eq: "x" } },
      }),
    ).toEqual({ input: [{ name: "a", kind: "main" }, { name: "b" }] });
  });

  it("keeps scalars, nulls and unknown scalars whole", () => {
    const { operations } = cleanDocument(
      gql`
        query p($uri: String!, $levels: Int) {
          getPage(uri: $uri, levels: $levels)
        }
      `,
      schema,
    );
    expect(
      cleanVariables(operations[0], schema, { uri: "/a", levels: null, x: 1 }),
    ).toEqual({ uri: "/a", levels: null });
  });
});
