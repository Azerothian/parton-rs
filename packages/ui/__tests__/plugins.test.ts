import { describe, expect, it } from "vitest";
import pkg from "../package.json";
import { print } from "graphql";
import {
  buildRegistry,
  checkRequires,
  definePartonPlugin,
} from "../src/plugins/registry";
import { satisfies, validRange } from "../src/plugins/semver";
import { holds, needsContext, schemaHas } from "../src/plugins/gate";
import { fallbacks, translate } from "../src/i18n";
import { gql } from "../src/gql";
import { mockSchema } from "../src/testing";
import { PARTON_UI_VERSION } from "../src/version";
import type { PartonPlugin } from "../src/plugins/types";

const A = () => null;
const B = () => null;
const C = () => null;

const plugin = (p: Partial<PartonPlugin> & { id: string }): PartonPlugin => ({
  version: "1.0.0",
  extensions: [],
  ...p,
});

describe("semver", () => {
  it.each([
    ["1.2.3", "^1.0.0", true],
    ["2.0.0", "^1.0.0", false],
    ["2.0.0-rc.1", "^1.0.0", false],
    ["0.3.1", "^0.3.0", true],
    ["0.4.0", "^0.3.0", false],
    ["0.0.4", "^0.0.3", false],
    ["1.2.9", "~1.2.3", true],
    ["1.3.0", "~1.2.3", false],
    ["1.5.0", ">=1.2.0 <2", false],
    ["1.5.0", ">=1.2.0 <2.0.0", true],
    ["3.0.0", "^1.0.0 || ^3.0.0", true],
    ["1.4.2", "1.x", true],
    ["1.4.2", "1.4", true],
    ["1.4.2", "*", true],
    ["1.4.2", "1.4.2", true],
    ["1.4.2", "=1.4.3", false],
    ["1.0.0-alpha", "<1.0.0", true],
    ["nope", "*", false],
  ])("%s in %s: %s", (v, r, ok) => {
    expect(satisfies(v, r)).toBe(ok);
  });

  it("knows a range it cannot read", () => {
    expect(validRange("^1 || >=2.0.0")).toBe(true);
    expect(validRange("banana")).toBe(false);
    expect(satisfies("1.0.0", "banana")).toBe(false);
  });

  it("this package's version is package.json's", () => {
    expect(PARTON_UI_VERSION).toBe(pkg.version);
  });
});

describe("checkRequires", () => {
  it("orders dependencies first and refuses what does not hold, transitively", () => {
    const { accepted, problems } = checkRequires(
      [
        plugin({ id: "c", requires: { plugins: { b: "^1" } } }),
        plugin({ id: "b", requires: { plugins: { a: "^1" } } }),
        plugin({ id: "a" }),
        plugin({ id: "old", requires: { ui: "^9.0.0" } }),
        plugin({ id: "needsOld", requires: { plugins: { old: "*" } } }),
        plugin({ id: "missing", requires: { plugins: { nowhere: "*" } } }),
        plugin({ id: "range", requires: { plugins: { a: "^2" } } }),
        plugin({ id: "x", requires: { plugins: { y: "*" } } }),
        plugin({ id: "y", requires: { plugins: { x: "*" } } }),
        plugin({ id: "bad id" }),
        plugin({ id: "app" }),
        plugin({ id: "a", version: "1.1.0" }),
        plugin({ id: "v", version: "one" }),
      ],
      "0.3.0",
    );
    expect(accepted.map((p) => p.id)).toEqual(["a", "b", "c"]);
    expect(accepted[0]!.version).toBe("1.0.0");
    const msg = Object.fromEntries(problems.map((p) => [p.plugin, p.message]));
    expect(msg.old).toMatch(/requires @parton\/ui \^9.0.0/);
    expect(msg.needsOld).toMatch(/requires old, which was refused/);
    expect(msg.missing).toMatch(/nowhere, which is not loaded/);
    expect(msg.range).toMatch(/requires a \^2, loaded is 1.0.0/);
    expect(msg.x).toMatch(/cycle/);
    expect(msg.y).toMatch(/cycle/);
    expect(msg["bad id"]).toMatch(/bad plugin id/);
    expect(msg.app).toMatch(/bad plugin id/);
    expect(msg.v).toMatch(/bad version/);
    expect(
      problems.some((p) => p.plugin === "a" && /twice/.test(p.message)),
    ).toBe(true);
  });

  it("does not depend on the order it is given", () => {
    const ps = [
      plugin({ id: "z" }),
      plugin({ id: "m", requires: { plugins: { z: "*" } } }),
      plugin({ id: "a" }),
    ];
    const one = checkRequires(ps, "0.3.0").accepted.map((p) => p.id);
    const two = checkRequires([...ps].reverse(), "0.3.0").accepted.map(
      (p) => p.id,
    );
    expect(one).toEqual(["a", "z", "m"]);
    expect(two).toEqual(one);
  });
});

describe("buildRegistry", () => {
  const base = definePartonPlugin({
    id: "base",
    version: "1.2.0",
    locales: { en: { home: "Home" } },
    extensions: [
      {
        kind: "layout",
        path: "/layouts/main",
        itemType: "folder",
        component: A,
      },
      { kind: "sublayout", path: "/sublayouts/text", component: A },
      { kind: "slot", slot: "header", name: "user", order: 2, component: A },
      { kind: "slot", slot: "header", name: "logo", order: 1, component: B },
      { kind: "route", path: "/login", component: A },
      { kind: "nav", id: "home", title: "home", to: "/" },
      { kind: "field-control", control: "st", component: A },
      { kind: "provider", name: "theme", order: 2, component: A },
    ],
  });

  it("registers each kind under its key", () => {
    const r = buildRegistry([base], { uiVersion: "0.3.0" });
    expect(r.problems).toEqual([]);
    expect(r.layouts.get("/layouts/main")?.extensionId).toBe(
      "layout:base//layouts/main",
    );
    expect(r.layoutsByType.get("folder")?.component).toBe(A);
    expect(r.sublayouts.get("/sublayouts/text")?.plugin).toBe("base");
    expect(r.slots.get("header")!.map((e) => e.name)).toEqual(["logo", "user"]);
    expect(r.routes.map((e) => e.path)).toEqual(["/login"]);
    expect(r.nav.map((e) => e.id)).toEqual(["home"]);
    expect(r.fieldControls.get("st")?.component).toBe(A);
    expect(r.providers.map((e) => e.extensionId)).toEqual([
      "provider:base/theme",
    ]);
    expect(r.locales.get("en")?.get("base")).toEqual({ home: "Home" });
  });

  it("keeps the first of a clash, and replaces only through a declared override of a required plugin", () => {
    const clash = plugin({
      id: "clash",
      extensions: [
        { kind: "sublayout", path: "/sublayouts/text", component: B },
      ],
    });
    const sneaky = plugin({
      id: "sneaky",
      extensions: [
        {
          kind: "sublayout",
          path: "/sublayouts/text",
          component: B,
          overrides: "base",
        },
      ],
    });
    const theme = plugin({
      id: "theme",
      requires: { plugins: { base: "^1.2" } },
      extensions: [
        {
          kind: "sublayout",
          path: "/sublayouts/text",
          component: C,
          overrides: "base",
        },
        {
          kind: "slot",
          slot: "header",
          name: "logo",
          component: C,
          overrides: "base",
        },
      ],
    });
    const r = buildRegistry([theme, sneaky, clash, base], {
      uiVersion: "0.3.0",
    });
    expect(r.sublayouts.get("/sublayouts/text")?.component).toBe(C);
    expect(r.slots.get("header")!.find((e) => e.name === "logo")?.plugin).toBe(
      "theme",
    );
    const msgs = r.problems.map((p) => `${p.plugin}: ${p.message}`);
    expect(msgs).toEqual([
      expect.stringMatching(
        /^clash: clashes with sublayout:base\/\/sublayouts\/text/,
      ),
      expect.stringMatching(/^sneaky: overrides base without requiring it/),
    ]);
  });

  it("drops a bad extension and keeps the rest", () => {
    const r = buildRegistry(
      [
        plugin({
          id: "p",
          extensions: [
            { kind: "layout", component: A } as never,
            { kind: "widget", component: A } as never,
            { kind: "sublayout", path: "/s", component: undefined } as never,
            { kind: "field-control", control: "other/x", component: A },
            { kind: "field-control", control: "p/x", component: A },
          ],
        }),
      ],
      { uiVersion: "0.3.0" },
    );
    expect([...r.fieldControls.keys()]).toEqual(["p/x"]);
    expect(r.problems.map((p) => p.message)).toEqual([
      "extension dropped: a layout needs a path or an itemType",
      'extension dropped: unknown extension kind "widget"',
      "extension dropped: no component",
      'extension dropped: a named control must start with "p/"',
    ]);
  });

  it("puts the app's own maps and words over any plugin's", () => {
    const r = buildRegistry([base], {
      uiVersion: "0.3.0",
      app: {
        extensions: [{ kind: "layout", path: "/layouts/main", component: C }],
        locales: { en: { base: { home: "Start" }, parton: { loading: "…" } } },
      },
    });
    expect(r.problems).toEqual([]);
    expect(r.layouts.get("/layouts/main")?.plugin).toBe("app");
    // the type mapping is the plugin's own entry, untouched
    expect(r.layoutsByType.get("folder")?.plugin).toBe("base");
    expect(r.locales.get("en")?.get("base")?.home).toBe("Start");
    expect(r.locales.get("en")?.get("parton")?.loading).toBe("…");
  });
});

describe("gates", () => {
  it("follows the schema's fields through their types", () => {
    expect(
      schemaHas(mockSchema, "query.classMethods.User.getCurrentUser"),
    ).toBe(true);
    expect(schemaHas(mockSchema, "query.classMethods.User.nope")).toBe(false);
    expect(schemaHas(mockSchema, "mutation.models")).toBe(false);
    expect(schemaHas(mockSchema, "query")).toBe(false);
    expect(schemaHas(mockSchema, "bogus.getPage")).toBe(false);
  });

  it("holds without needs, not when needs throws", () => {
    const ctx = needsContext(mockSchema, undefined);
    expect(holds(undefined, ctx)).toBe(true);
    expect(holds((c) => c.has("query.getPage"), ctx)).toBe(true);
    expect(holds((c) => !!c.user, ctx)).toBe(false);
    expect(
      holds(() => {
        throw new Error("x");
      }, ctx),
    ).toBe(false);
  });
});

describe("translate", () => {
  const locales = new Map([
    ["en", new Map([["p", { hi: "Hi {name}", only: "en only" }]])],
    ["fr", new Map([["p", { hi: "Salut {name}" }]])],
  ]);

  it("falls back language, base, en, the package's words, the key", () => {
    expect(fallbacks("fr-CA")).toEqual(["fr-CA", "fr", "en"]);
    expect(translate(locales, "fr-CA", "p", "hi", { name: "A" })).toBe(
      "Salut A",
    );
    expect(translate(locales, "fr", "p", "only")).toBe("en only");
    expect(translate(locales, "fr", "parton", "notFound")).toBe(
      "404: Not Found",
    );
    expect(translate(locales, "fr", "p", "missing {x}", { x: 1 })).toBe(
      "missing 1",
    );
    expect(translate(locales, "en", "p", "hi")).toBe("Hi {name}");
  });

  it("picks the plural form for a numeric count", () => {
    const words = new Map<string, Map<string, Record<string, string>>>([
      [
        "en",
        new Map([
          [
            "p",
            {
              items_one: "{count} item",
              items_other: "{count} items",
              files: "{count} file(s)",
            },
          ],
        ]),
      ],
      [
        "pl",
        new Map([
          [
            "p",
            {
              items_one: "{count} plik",
              items_few: "{count} pliki",
              items_other: "{count} plików",
            },
          ],
        ]),
      ],
    ]);
    expect(translate(words, "en", "p", "items", { count: 1 })).toBe("1 item");
    expect(translate(words, "en", "p", "items", { count: 0 })).toBe("0 items");
    expect(translate(words, "pl", "p", "items", { count: 3 })).toBe("3 pliki");
    expect(translate(words, "pl", "p", "items", { count: 5 })).toBe("5 plików");
    // a language without the word falls back, plurals still chosen
    expect(translate(words, "de", "p", "items", { count: 2 })).toBe("2 items");
    // no plural forms: the key itself; no count: never a plural form
    expect(translate(words, "en", "p", "files", { count: 2 })).toBe(
      "2 file(s)",
    );
    expect(translate(words, "en", "p", "items")).toBe("items");
    // inherited names are not words
    expect(translate(words, "en", "p", "constructor")).toBe("constructor");
    expect(translate(words, "en", "parton", "empty")).toBe("Nothing here yet");
  });
});

describe("gql", () => {
  it("adds interpolated fragments once, after the document", () => {
    const UserFields = gql`
      fragment UserFields on User {
        id
        userName
      }
    `;
    const doc = gql`
      query q {
        a {
          ...UserFields
        }
        b {
          ...UserFields
        }
      }
      ${UserFields}
      ${UserFields}
    `;
    const printed = print(doc);
    expect(printed.match(/fragment UserFields/g)).toHaveLength(1);
    expect(doc.definitions).toHaveLength(2);
    // same text, same document
    expect(gql`
      query q {
        a
      }
    `).toBe(gql`
      query q {
        a
      }
    `);
  });
});
