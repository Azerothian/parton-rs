import { describe, expect, it, vi } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import {
  allowedUrl,
  loadPlugins,
  manifestEntries,
  pluginOf,
  SHARED_GLOBAL,
  type PluginHost,
} from "../src/plugins/loader";
import { SHARED_SPECIFIERS, installShared } from "../src/plugins/shared";
import * as viteHelper from "../src/vite";
import { definePartonPlugin } from "../src/plugins/registry";
import { usePartonUIConfig } from "../src/managers/config";
import { WithParton } from "../src/testing";
import type { PartonPlugin, Problem } from "../src/plugins/types";

const plugin = (id: string, version = "1.0.0"): PartonPlugin => ({
  id,
  version,
  extensions: [],
});

const host: PluginHost = { version: "0.3.0", shared: { react: "R" } };

const json = (v: unknown, status = 200) =>
  new Response(JSON.stringify(v), {
    status,
    headers: { "content-type": "application/json" },
  });

describe("pluginOf", () => {
  it("takes a plugin, a default export, or a factory given the host", async () => {
    expect((await pluginOf(plugin("a"), host)).id).toBe("a");
    expect((await pluginOf({ default: plugin("b") }, host)).id).toBe("b");
    const factory = vi.fn((h: PluginHost) => ({
      ...plugin("c"),
      version: h.version,
    }));
    expect(await pluginOf({ default: factory }, host)).toMatchObject({
      id: "c",
      version: "0.3.0",
    });
    expect(factory).toHaveBeenCalledWith(host);
    expect((await pluginOf(async () => plugin("d"), host)).id).toBe("d");
    await expect(pluginOf({ default: 42 }, host)).rejects.toThrow(
      /exports no plugin/,
    );
  });
});

describe("allowedUrl", () => {
  const base = "https://app.example/admin/index.html";
  it("resolves against the base and keeps to allowed origins", () => {
    expect(allowedUrl("plugins/a.js", base, [])).toBe(
      "https://app.example/admin/plugins/a.js",
    );
    expect(allowedUrl("/p/a.js", base, [])).toBe("https://app.example/p/a.js");
    expect(() => allowedUrl("https://evil.example/a.js", base, [])).toThrow(
      /not on an allowed origin/,
    );
    expect(
      allowedUrl("https://cdn.example/a.js", base, ["https://cdn.example"]),
    ).toBe("https://cdn.example/a.js");
    expect(allowedUrl("https://any.example/a.js", base, ["*"])).toBe(
      "https://any.example/a.js",
    );
    expect(() => allowedUrl("data:text/javascript,1", base, ["*"])).toThrow(
      /not http/,
    );
  });
});

describe("manifestEntries", () => {
  it("reads both shapes and skips bad entries", () => {
    const e = { id: "a", entry: "a/plugin.js" };
    expect(manifestEntries({ plugins: [e, { id: 1 }] })).toEqual([e]);
    expect(manifestEntries([e])).toEqual([e]);
    expect(() => manifestEntries({ nope: 1 })).toThrow(/not a plugin manifest/);
  });
});

describe("loadPlugins", () => {
  const base = "https://app.example/";

  it("loads every kind of source; a failure stays its own", async () => {
    const modules: Record<string, unknown> = {
      "https://app.example/plugins/url/plugin.js": { default: plugin("url") },
      "https://app.example/plugins/news/1.2.0/plugin.js": {
        default: () => plugin("news", "1.2.0"),
      },
      "https://app.example/plugins/liar/plugin.js": {
        default: plugin("other"),
      },
      "https://app.example/plugins/old/plugin.js": {
        default: plugin("old", "0.1.0"),
      },
    };
    const importer = vi.fn(async (url: string) => {
      if (url in modules) return modules[url];
      throw new Error(`no module ${url}`);
    });
    const fetchImpl = vi.fn(async (url: RequestInfo | URL) =>
      String(url) === "https://app.example/plugins/plugins.json"
        ? json({
            plugins: [
              { id: "news", version: "1.2.0", entry: "news/1.2.0/plugin.js" },
              { id: "liar", entry: "liar/plugin.js" },
              { id: "old", version: "1.0.0", entry: "old/plugin.js" },
              { id: "gone", entry: "gone/plugin.js" },
              { id: "far", entry: "https://evil.example/plugin.js" },
            ],
          })
        : json({}, 404),
    ) as unknown as typeof fetch;

    const { plugins, problems } = await loadPlugins(
      [
        plugin("static"),
        () => Promise.resolve({ default: plugin("lazy") }),
        () => Promise.reject(new Error("chunk failed")),
        { url: "plugins/url/plugin.js", id: "url" },
      ],
      {
        manifests: ["/plugins/plugins.json", "/plugins/missing.json"],
        fetch: fetchImpl,
        init: { credentials: "include" },
        importer,
        base,
        host,
      },
    );
    expect(plugins.map((p) => p.id)).toEqual(["static", "lazy", "url", "news"]);
    const byPlugin = Object.fromEntries(
      problems.map((p: Problem) => [p.plugin, p.message]),
    );
    expect(byPlugin).toEqual({
      "plugins[2]": "not loaded: chunk failed",
      liar: expect.stringMatching(/declares plugin other, not liar/),
      old: expect.stringMatching(/is old 0.1.0, not 1.0.0/),
      gone: expect.stringMatching(
        /no module https:\/\/app.example\/plugins\/gone/,
      ),
      far: expect.stringMatching(/not on an allowed origin/),
      "/plugins/missing.json": expect.stringMatching(/answered 404/),
    });
    expect(fetchImpl).toHaveBeenCalledWith(
      "https://app.example/plugins/plugins.json",
      expect.objectContaining({ credentials: "include" }),
    );
  });

  it("gives up on a source that takes too long", async () => {
    const { plugins, problems } = await loadPlugins(
      [() => new Promise(() => {}), plugin("ok")],
      { timeout: 20, base, host },
    );
    expect(plugins.map((p) => p.id)).toEqual(["ok"]);
    expect(problems[0]!.message).toMatch(/took longer than 20 ms/);
  });
});

describe("shared modules", () => {
  it("installs the app's copies, and the vite helper shares the same set", () => {
    installShared({ "my-kit": { Button: 1 } });
    const g = (globalThis as Record<string, unknown>)[SHARED_GLOBAL] as Record<
      string,
      unknown
    >;
    for (const s of SHARED_SPECIFIERS) expect(g[s]).toBeDefined();
    expect(g["my-kit"]).toEqual({ Button: 1 });
    expect((g["@parton/ui"] as { installShared: unknown }).installShared).toBe(
      installShared,
    );
    expect(viteHelper.SHARED).toEqual([...SHARED_SPECIFIERS]);
    expect(viteHelper.SHARED_GLOBAL).toBe(SHARED_GLOBAL);
  });
});

describe("the config manager", () => {
  const routed = (id: string, path: string, text: string) =>
    definePartonPlugin({
      id,
      version: "1.0.0",
      extensions: [{ kind: "route", path, component: () => <p>{text}</p> }],
    });

  it("waits for imported and manifest plugins, then routes to them", async () => {
    const problems: Problem[] = [];
    const importPlugin = vi.fn(async (url: string) => {
      if (url.endsWith("/plugins/remote/plugin.js")) {
        return { default: routed("remote", "/remote", "from the manifest") };
      }
      throw new Error("nope");
    });
    render(
      <WithParton
        path="/remote"
        files={{
          "/plugins.json": {
            plugins: [
              { id: "remote", entry: "/plugins/remote/plugin.js" },
              { id: "broken", entry: "/plugins/broken/plugin.js" },
            ],
          },
        }}
        config={{
          plugins: [
            () => Promise.resolve({ default: routed("lazy", "/lazy", "lazy") }),
          ],
          pluginManifests: "/plugins.json",
          importPlugin,
          onProblems: (p) => problems.push(...p),
        }}
      />,
    );
    expect(screen.getByText("Loading")).toBeInTheDocument();
    await screen.findByText("from the manifest");
    expect(problems).toEqual([
      { plugin: "broken", message: "not loaded: nope" },
    ]);
  });

  it("with awaitPlugins false, renders at once and adds the plugins when they are in", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    let loading: boolean[] = [];
    function Probe() {
      loading.push(usePartonUIConfig().pluginsLoading);
      return null;
    }
    render(
      <WithParton
        config={{
          awaitPlugins: false,
          plugins: [
            async () => {
              await gate;
              return {
                default: definePartonPlugin({
                  id: "late",
                  version: "1.0.0",
                  extensions: [
                    {
                      kind: "slot",
                      slot: "s",
                      name: "x",
                      component: () => <b>late</b>,
                    },
                  ],
                }),
              };
            },
          ],
        }}
      >
        <Probe />
        <SlotProbe />
      </WithParton>,
    );
    await waitFor(() => expect(loading).toContain(true));
    expect(screen.queryByText("late")).toBeNull();
    release();
    await screen.findByText("late");
    expect(loading.at(-1)).toBe(false);
    loading = [];
  });
});

import Slot from "../src/controls/slot";
function SlotProbe() {
  return <Slot name="s" />;
}
