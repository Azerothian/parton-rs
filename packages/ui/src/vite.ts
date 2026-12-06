/// <reference types="@types/node" />
/**
 * `@parton/ui/vite`: builds a plugin as one ES module (`dist/plugin.js`,
 * with its lazy chunks beside it) for an app to import at run time.
 *
 * ```ts
 * // vite.config.ts
 * import react from "@vitejs/plugin-react";
 * import { partonPlugin } from "@parton/ui/vite";
 * export default defineConfig({ plugins: [react(), partonPlugin({ entry: "src/plugin.tsx" })] });
 * ```
 *
 * Imports of the shared modules (`react`, `react-dom` and
 * `react-dom/client`, the JSX runtimes, `react-router` (and `react-router/dom`,
 * `react-router-dom`), `@tanstack/react-query`, `graphql`, `@parton/ui`, and
 * any `shared` given) are not bundled: each becomes a module that reads the
 * app's copy from `globalThis.__PARTON_SHARED__` (put there by the app
 * before it imports the plugin), with the same named exports.
 */
import path from "node:path";
import { createRequire } from "node:module";
import type { Plugin } from "vite";

/** `globalThis` key of the shared modules (the loader's `SHARED_GLOBAL`; a test keeps them equal) */
export const SHARED_GLOBAL = "__PARTON_SHARED__";

/** the loader's `SHARED_SPECIFIERS` (a test keeps them equal) */
export const SHARED = [
  "react",
  "react-dom",
  "react-dom/client",
  "react/jsx-runtime",
  "react/jsx-dev-runtime",
  "react-router",
  "react-router/dom",
  "react-router-dom",
  "@tanstack/react-query",
  "graphql",
  "@parton/ui",
];

const PREFIX = "\0parton-shared:";
const IDENT = /^[A-Za-z_$][A-Za-z0-9_$]*$/;
const RESERVED = new Set(["default", "__esModule", "module.exports"]);

export interface PartonPluginOptions {
  /** the module whose default export is the plugin (default `src/plugin.tsx`) */
  entry?: string;
  /** the output file name (default `plugin.js`) */
  fileName?: string;
  /** more specifiers the app shares (it passes them to `installShared`) */
  shared?: string[];
}

/**
 * The code of the module standing in for shared `spec`: its named exports
 * as the project's copy has them (read at build time), each taken from the
 * app's copy at run time.
 */
export function sharedModuleCode(spec: string, names: string[]): string {
  const key = JSON.stringify(spec);
  const lines = [
    `const shared = globalThis[${JSON.stringify(SHARED_GLOBAL)}];`,
    `const m = shared && shared[${key}];`,
    `if (!m) throw new Error(${JSON.stringify(
      `@parton/ui: the app shares no ${spec}; import this plugin through @parton/ui`,
    )});`,
    `export default (m.default !== undefined ? m.default : m);`,
  ];
  for (const n of [...new Set(names)].sort()) {
    if (IDENT.test(n) && !RESERVED.has(n)) {
      lines.push(`export const ${n} = m[${JSON.stringify(n)}];`);
    }
  }
  return lines.join("\n") + "\n";
}

/** The Vite plugin (see the module comment). */
export function partonPlugin(options: PartonPluginOptions = {}): Plugin {
  const shared = new Set([...SHARED, ...(options.shared ?? [])]);
  let root = process.cwd();
  return {
    name: "parton-plugin",
    enforce: "pre",
    config(config, env) {
      root = path.resolve(config.root ?? process.cwd());
      return {
        base: config.base ?? "./",
        define: {
          "process.env.NODE_ENV": JSON.stringify(
            env.mode === "development" ? "development" : "production",
          ),
        },
        build: {
          // no data: URLs (a strict CSP refuses them)
          assetsInlineLimit: 0,
          lib: {
            entry: path.resolve(root, options.entry ?? "src/plugin.tsx"),
            formats: ["es"],
            fileName: () => options.fileName ?? "plugin.js",
          },
        },
      };
    },
    resolveId(id) {
      return shared.has(id) ? PREFIX + id : null;
    },
    load(id) {
      if (!id.startsWith(PREFIX)) return null;
      const spec = id.slice(PREFIX.length);
      let names: string[] = [];
      try {
        // the project's own copy, for the names it exports
        const req = createRequire(path.join(root, "package.json"));
        const mod = req(spec) as Record<string, unknown>;
        names = Object.keys(mod);
      } catch (e) {
        this.warn(
          `@parton/ui/vite: cannot read ${spec}'s exports (${String(e)}); only its default export is shared`,
        );
      }
      return sharedModuleCode(spec, names);
    },
  };
}

export default partonPlugin;
