// @vitest-environment node
import { afterAll, describe, expect, it } from "vitest";
import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { build } from "vite";
import react from "@vitejs/plugin-react";
import { createElement } from "react";
import { renderToString } from "react-dom/server";
import { partonPlugin, sharedModuleCode } from "../src/vite";
import { installShared } from "../src/plugins/shared";
import { pluginOf, defaultHost } from "../src/plugins/loader";
import type { RouteExtension } from "../src/plugins/types";

// inside the package, so the build resolves react from its node_modules
const root = fs.mkdtempSync(path.join(__dirname, "..", ".tmp-plugin-"));

afterAll(() => {
  fs.rmSync(root, { recursive: true, force: true });
});

describe("@parton/ui/vite", () => {
  it("builds a plugin that runs on the app's React", async () => {
    fs.mkdirSync(path.join(root, "src"));
    fs.writeFileSync(path.join(root, "package.json"), '{"type":"module"}');
    fs.writeFileSync(
      path.join(root, "src", "plugin.tsx"),
      `import { useState } from "react";
import { useInRouterContext } from "react-router-dom";
function Counter() {
  const [n] = useState(41);
  return <p>{n + 1}{useInRouterContext() ? "" : " outside a router"}</p>;
}
export default (host) => ({
  id: "built",
  version: "1.0.0",
  requires: { ui: "^" + host.version },
  extensions: [{ kind: "route", path: "/built", component: Counter }],
});
`,
    );
    await build({
      root,
      configFile: false,
      logLevel: "silent",
      plugins: [react(), partonPlugin()],
      build: { outDir: "dist", minify: false },
    });
    const out = path.join(root, "dist", "plugin.js");
    const code = fs.readFileSync(out, "utf-8");
    // nothing bundled or imported by bare name: React comes from the app
    expect(code).not.toMatch(/from\s+["'](react|react-router-dom)/);
    // no copy of React's own code (only stand-ins re-exporting the app's)
    expect(code).not.toMatch(
      /react\.(production|development)|function useState\(/,
    );
    expect(code).toContain("__PARTON_SHARED__");

    installShared();
    const mod = (await import(
      /* @vite-ignore */ pathToFileURL(out).href
    )) as unknown;
    const p = await pluginOf(mod, defaultHost());
    expect(p.id).toBe("built");
    // its hooks run on this React (a second copy would throw)
    const route = p.extensions[0] as RouteExtension;
    expect(renderToString(createElement(route.component as never))).toBe(
      "<p>42<!-- --> outside a router</p>",
    );
  }, 60_000);

  it("generates a stand-in module with the shared module's names", () => {
    const code = sharedModuleCode("react", ["useState", "default", "bad-name"]);
    expect(code).toContain('const m = shared && shared["react"];');
    expect(code).toContain('export const useState = m["useState"];');
    expect(code).not.toContain("bad-name");
    expect(code).not.toMatch(/export const default/);
  });
});
