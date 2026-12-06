/**
 * Loading plugins at run time: from a dynamic `import()` the app wrote, from
 * an ES module URL, or from a manifest (`plugins.json`) an endpoint serves.
 *
 * A plugin module's default export (or the module itself) is a plugin, or
 * a factory `(host) => plugin` (sync or async). A module built with
 * `@parton/ui/vite` takes React, the router, React Query, graphql and
 * `@parton/ui` from the host (`installShared`), so it runs on the app's
 * copies (one React, one context).
 *
 * Every source loads on its own, with a time limit: one that fails, times
 * out, comes from an origin not allowed, or is not the plugin its manifest
 * names is reported as a problem and the rest still load.
 */
import { PARTON_UI_VERSION } from "../version";
import type { PartonPlugin, Problem } from "./types";

/** What a plugin factory gets from the app. */
export interface PluginHost {
  /** `@parton/ui`'s version */
  version: string;
  /** the modules the app shares (`react`, `@parton/ui`, ...), by specifier */
  shared: Record<string, unknown>;
}

export type PluginFactory = (
  host: PluginHost,
) => PartonPlugin | Promise<PartonPlugin>;

/** What a plugin module may export (as its default, or as itself). */
export type PluginModule =
  PartonPlugin | PluginFactory | { default: PartonPlugin | PluginFactory };

/** One entry of a manifest, or a URL given in the config. */
export interface PluginUrl {
  /** the ES module's URL (relative: to the manifest, else the document) */
  url: string;
  /** the id the module must declare (a manifest's entries always have one) */
  id?: string;
  /** the version the module must declare */
  version?: string;
}

/**
 * A plugin in the config: the plugin itself, a function that imports it
 * (`() => import("./news")`, bundled with the app, loaded when the app
 * starts), or a URL to import at run time.
 */
export type PluginSource =
  PartonPlugin | (() => Promise<PluginModule> | PluginModule) | PluginUrl;

/**
 * A manifest: `{"plugins": [{"id", "version"?, "entry"}]}` (or the array
 * alone); `entry` is the module's URL, relative to the manifest's.
 */
export interface PluginManifest {
  plugins: { id: string; version?: string; entry: string }[];
}

export interface LoadPluginsOptions {
  /** manifest URLs to fetch (each a list of modules to import) */
  manifests?: string[];
  /** fetches the manifests (default: the global `fetch`) */
  fetch?: typeof fetch;
  /** merged into each manifest request (e.g. `credentials`) */
  init?: RequestInit;
  /** imports a module URL (default: `import()`) */
  importer?: (url: string) => Promise<unknown>;
  /** the URL relative URLs in the config resolve against (default: the document's) */
  base?: string;
  /**
   * Origins modules may be imported from, besides the base's own (`"*"`:
   * any). A module runs with the app's rights: list only origins you trust.
   */
  origins?: string[];
  /** ms each source (a manifest, then each module) may take (default 10000) */
  timeout?: number;
  /** given to factories (default: the shared modules `installShared` set) */
  host?: PluginHost;
}

export interface LoadedPlugins {
  /** in the order given (manifests' entries after the config's) */
  plugins: PartonPlugin[];
  problems: Problem[];
}

/** The global the shared modules live under (see `@parton/ui/vite`). */
export const SHARED_GLOBAL = "__PARTON_SHARED__";

const sharedGlobal = () =>
  (globalThis as Record<string, unknown>)[SHARED_GLOBAL] as
    Record<string, unknown> | undefined;

/** The host factories get: the shared modules `installShared` set. */
export function defaultHost(): PluginHost {
  return { version: PARTON_UI_VERSION, shared: { ...sharedGlobal() } };
}

const isObject = (v: unknown): v is Record<string, unknown> =>
  !!v && typeof v === "object";

export const isPluginUrl = (s: unknown): s is PluginUrl =>
  isObject(s) && typeof s.url === "string" && !("extensions" in s);

function isPlugin(v: unknown): v is PartonPlugin {
  return isObject(v) && typeof v.id === "string" && Array.isArray(v.extensions);
}

/** Whether `sources` are all plugins already (nothing to load). */
export function allLoaded(sources: readonly PluginSource[]): boolean {
  return sources.every(isPlugin);
}

function withTimeout<T>(p: Promise<T>, ms: number, what: string): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const t = setTimeout(
      () => reject(new Error(`${what} took longer than ${ms} ms`)),
      ms,
    );
    p.then(
      (v) => {
        clearTimeout(t);
        resolve(v);
      },
      (e: unknown) => {
        clearTimeout(t);
        reject(e instanceof Error ? e : new Error(String(e)));
      },
    );
  });
}

/** The plugin a module gives: its default (or itself), a factory called with `host`. */
export async function pluginOf(
  mod: unknown,
  host: PluginHost,
): Promise<PartonPlugin> {
  let v: unknown = mod;
  if (isObject(v) && "default" in v && !isPlugin(v)) v = v.default;
  if (typeof v === "function") v = await (v as PluginFactory)(host);
  if (!isPlugin(v)) {
    throw new Error("the module exports no plugin (id and extensions)");
  }
  return v;
}

function documentBase(): string {
  if (typeof document !== "undefined" && document.baseURI) {
    return document.baseURI;
  }
  if (typeof location !== "undefined") return location.href;
  return "http://localhost/";
}

/** `url` resolved against `base`, if its origin is allowed (else an Error). */
export function allowedUrl(
  url: string,
  base: string,
  origins: readonly string[],
): string {
  let u: URL;
  try {
    u = new URL(url, base);
  } catch {
    throw new Error(`bad plugin URL ${url}`);
  }
  if (u.protocol !== "https:" && u.protocol !== "http:") {
    throw new Error(`plugin URL ${u.href} is not http(s)`);
  }
  const own = new URL(base).origin;
  if (
    u.origin !== own &&
    !origins.includes("*") &&
    !origins.includes(u.origin)
  ) {
    throw new Error(
      `plugin URL ${u.href} is not on an allowed origin (${[own, ...origins].join(", ")})`,
    );
  }
  return u.href;
}

/** The entries of a manifest answer (`{plugins: [...]}` or the array alone). */
export function manifestEntries(body: unknown): PluginManifest["plugins"] {
  const list = Array.isArray(body)
    ? body
    : isObject(body) && Array.isArray(body.plugins)
      ? body.plugins
      : undefined;
  if (!list) throw new Error("not a plugin manifest");
  return list.filter(
    (e): e is PluginManifest["plugins"][number] =>
      isObject(e) && typeof e.id === "string" && typeof e.entry === "string",
  );
}

const defaultImporter = (url: string): Promise<unknown> =>
  import(/* @vite-ignore */ url);

/** Loads `sources` and the manifests' modules (see the module comment). */
export async function loadPlugins(
  sources: readonly PluginSource[],
  options: LoadPluginsOptions = {},
): Promise<LoadedPlugins> {
  const timeout = options.timeout ?? 10_000;
  const base = options.base ?? documentBase();
  const origins = options.origins ?? [];
  const importer = options.importer ?? defaultImporter;
  const host = options.host ?? defaultHost();
  const fetchImpl = options.fetch ?? globalThis.fetch.bind(globalThis);
  const problems: Problem[] = [];

  const fromUrl = async (u: PluginUrl, against: string) => {
    const href = allowedUrl(u.url, against, origins);
    const p = await pluginOf(
      await withTimeout(importer(href), timeout, `importing ${href}`),
      host,
    );
    if (u.id !== undefined && p.id !== u.id) {
      throw new Error(`${href} declares plugin ${p.id}, not ${u.id}`);
    }
    if (u.version !== undefined && p.version !== u.version) {
      throw new Error(`${href} is ${p.id} ${p.version}, not ${u.version}`);
    }
    return p;
  };

  const label = (s: PluginSource, i: number) =>
    isPlugin(s) ? s.id : isPluginUrl(s) ? (s.id ?? s.url) : `plugins[${i}]`;

  const fromConfig = sources.map(async (s): Promise<PartonPlugin> => {
    if (isPlugin(s)) return s;
    if (isPluginUrl(s)) return fromUrl(s, base);
    if (typeof s === "function") {
      return pluginOf(
        await withTimeout(Promise.resolve(s()), timeout, "loading a plugin"),
        host,
      );
    }
    throw new Error("not a plugin, an import function or a URL");
  });

  const fromManifests = (options.manifests ?? []).map(async (m) => {
    const href = allowedUrl(m, base, origins);
    const res = await withTimeout(
      fetchImpl(href, {
        ...options.init,
        headers: { accept: "application/json", ...options.init?.headers },
      }),
      timeout,
      `fetching ${href}`,
    );
    if (!res.ok) throw new Error(`${href} answered ${res.status}`);
    const entries = manifestEntries(await res.json());
    const loaded = await Promise.allSettled(
      entries.map((e) =>
        fromUrl({ url: e.entry, id: e.id, version: e.version }, href),
      ),
    );
    return loaded.map((r, j) => ({ id: entries[j]!.id, r }));
  });

  // both settle at once: no rejection waits without a handler
  const [settled, manifests] = await Promise.all([
    Promise.allSettled(fromConfig),
    Promise.allSettled(fromManifests),
  ]);
  const plugins: PartonPlugin[] = [];
  settled.forEach((r, i) => {
    if (r.status === "fulfilled") plugins.push(r.value);
    else
      problems.push({
        plugin: label(sources[i]!, i),
        message: `not loaded: ${(r.reason as Error).message}`,
      });
  });
  for (const [i, m] of manifests.entries()) {
    if (m.status === "rejected") {
      problems.push({
        plugin: options.manifests![i]!,
        message: `manifest not loaded: ${(m.reason as Error).message}`,
      });
      continue;
    }
    for (const { id, r } of m.value) {
      if (r.status === "fulfilled") plugins.push(r.value);
      else
        problems.push({
          plugin: id,
          message: `not loaded: ${(r.reason as Error).message}`,
        });
    }
  }
  return { plugins, problems };
}
