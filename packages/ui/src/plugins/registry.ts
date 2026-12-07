/**
 * Plugins and the registry built from them. Pure: no React state, no I/O.
 *
 * `buildRegistry` never throws. A plugin it cannot take (a bad id, an
 * unmet `requires`, a dependency cycle) is refused, an extension it cannot
 * take is dropped, and each is reported in `problems`. The result does not
 * depend on the order the plugins are given in.
 */
import { parseVersion, satisfies, validRange } from "./semver";
import type {
  Entry,
  Extension,
  ExtensionKind,
  Locales,
  PartonPlugin,
  Problem,
  Registry,
} from "./types";

/** Declares a plugin (an identity function, for the types). */
export function definePartonPlugin<P extends PartonPlugin>(plugin: P): P {
  return plugin;
}

/** The plugin id `buildRegistry` gives the app's own `layouts` / `sublayouts` / `locales`. */
export const APP_PLUGIN_ID = "app";

const PLUGIN_ID = /^[A-Za-z_][A-Za-z0-9_-]*$/;

export interface CheckedPlugins {
  /** dependencies first, then by id */
  accepted: PartonPlugin[];
  problems: Problem[];
}

/**
 * The plugins whose `requires` hold, dependencies first. A plugin is
 * refused when its id or version is malformed, its id is taken, `requires.ui`
 * does not match `uiVersion`, a plugin it requires is missing, refused or
 * out of range, or it is in a dependency cycle.
 */
export function checkRequires(
  plugins: readonly PartonPlugin[],
  uiVersion: string,
): CheckedPlugins {
  const problems: Problem[] = [];
  const byId = new Map<string, PartonPlugin>();
  for (const p of plugins) {
    const id = typeof p?.id === "string" ? p.id : "?";
    if (!PLUGIN_ID.test(id) || id === APP_PLUGIN_ID) {
      problems.push({ plugin: id, message: `bad plugin id "${id}"` });
    } else if (byId.has(id)) {
      problems.push({
        plugin: id,
        message: "plugin id given twice; the first is kept",
      });
    } else if (typeof p.version !== "string" || !parseVersion(p.version)) {
      problems.push({
        plugin: id,
        message: `bad version "${String(p.version)}"`,
      });
    } else if (!Array.isArray(p.extensions)) {
      problems.push({ plugin: id, message: "extensions is not an array" });
    } else {
      byId.set(id, p);
    }
  }

  const refused = new Map<string, string>();
  for (const [id, p] of byId) {
    const ui = p.requires?.ui;
    if (ui !== undefined && (!validRange(ui) || !satisfies(uiVersion, ui))) {
      refused.set(id, `requires @parton/ui ${ui}, this is ${uiVersion}`);
      continue;
    }
    for (const [dep, range] of Object.entries(p.requires?.plugins ?? {})) {
      const d = byId.get(dep);
      if (!d) {
        refused.set(id, `requires plugin ${dep}, which is not loaded`);
        break;
      }
      if (!validRange(range) || !satisfies(d.version, range)) {
        refused.set(id, `requires ${dep} ${range}, loaded is ${d.version}`);
        break;
      }
    }
  }
  // a refused dependency refuses its dependents, to a fixpoint
  for (let changed = true; changed;) {
    changed = false;
    for (const [id, p] of byId) {
      if (refused.has(id)) continue;
      const dep = Object.keys(p.requires?.plugins ?? {}).find((d) =>
        refused.has(d),
      );
      if (dep) {
        refused.set(id, `requires ${dep}, which was refused`);
        changed = true;
      }
    }
  }

  // Kahn's sort; ties by id, so the order never depends on the input's
  const live = [...byId.keys()].filter((id) => !refused.has(id)).sort();
  const deps = new Map(
    live.map((id) => [
      id,
      new Set(Object.keys(byId.get(id)!.requires?.plugins ?? {})),
    ]),
  );
  const accepted: PartonPlugin[] = [];
  const done = new Set<string>();
  for (let progress = true; progress;) {
    progress = false;
    for (const id of live) {
      if (done.has(id)) continue;
      if ([...deps.get(id)!].every((d) => done.has(d))) {
        done.add(id);
        accepted.push(byId.get(id)!);
        progress = true;
        break;
      }
    }
  }
  for (const id of live) {
    if (!done.has(id)) refused.set(id, "in a dependency cycle");
  }
  for (const id of [...refused.keys()].sort()) {
    problems.push({ plugin: id, message: `refused: ${refused.get(id)}` });
  }
  return { accepted, problems };
}

/** The key two extensions of one kind clash on. */
function keyOf(e: Extension): string | undefined {
  switch (e.kind) {
    case "layout":
      return e.path !== undefined
        ? e.path
        : e.itemType !== undefined
          ? `type:${e.itemType}`
          : undefined;
    case "sublayout":
    case "route":
      return e.path;
    case "slot":
      return `${e.slot}#${e.name}`;
    case "nav":
      return e.id;
    case "field-control":
      return e.control;
    case "provider":
      return e.name;
  }
}

const KINDS: readonly ExtensionKind[] = [
  "layout",
  "sublayout",
  "slot",
  "route",
  "nav",
  "field-control",
  "provider",
];

function invalid(e: Extension, plugin: string): string | undefined {
  if (!e || typeof e !== "object" || !KINDS.includes(e.kind)) {
    return `unknown extension kind "${String((e as { kind?: unknown })?.kind)}"`;
  }
  if (keyOf(e) === undefined || keyOf(e) === "") {
    return e.kind === "layout"
      ? "a layout needs a path or an itemType"
      : "missing its key";
  }
  if ("component" in e && !e.component) return "no component";
  if (
    e.kind === "field-control" &&
    e.control.includes("/") &&
    !e.control.startsWith(`${plugin}/`) &&
    !e.overrides
  ) {
    return `a named control must start with "${plugin}/"`;
  }
  return undefined;
}

/** Words per language, then namespace (plugin id, or `parton` for this package's own), then key. */
export type AppLocales = Record<string, Record<string, Record<string, string>>>;

export interface BuildRegistryOptions {
  /** `@parton/ui`'s version, for `requires.ui` */
  uiVersion: string;
  /**
   * The app's own extensions and words (from the config's `layouts`,
   * `sublayouts` and `locales`). They come last and replace any plugin's
   * extension with the same key without declaring it: the app composes the
   * plugins.
   */
  app?: { extensions: Extension[]; locales?: AppLocales };
}

/** A registry from `plugins` (see the module comment). */
export function buildRegistry(
  plugins: readonly PartonPlugin[],
  options: BuildRegistryOptions,
): Registry {
  const { accepted, problems } = checkRequires(plugins, options.uiVersion);
  const byKind = new Map<ExtensionKind, Map<string, Entry>>(
    KINDS.map((k) => [k, new Map()]),
  );
  const typeLayouts = new Map<string, Entry>();
  const locales: Registry["locales"] = new Map();

  const addWords = (ns: string, words: Locales | undefined) => {
    for (const [lang, w] of Object.entries(words ?? {})) {
      const forLang =
        locales.get(lang) ?? new Map<string, Record<string, string>>();
      forLang.set(ns, { ...forLang.get(ns), ...w });
      locales.set(lang, forLang);
    }
  };

  const add = (plugin: PartonPlugin, e: Extension, isApp: boolean) => {
    const reason = invalid(e, plugin.id);
    if (reason) {
      problems.push({
        plugin: plugin.id,
        message: `extension dropped: ${reason}`,
      });
      return;
    }
    const key = keyOf(e)!;
    const entry = {
      ...e,
      plugin: plugin.id,
      extensionId: `${e.kind}:${plugin.id}/${key}`,
    } as Entry;
    const place = (map: Map<string, Entry>, k: string) => {
      const existing = map.get(k);
      if (!existing || isApp) {
        map.set(k, entry);
        return;
      }
      if (existing.plugin === plugin.id) {
        problems.push({
          plugin: plugin.id,
          extension: entry.extensionId,
          message: "given twice; the first is kept",
        });
        return;
      }
      if (e.overrides !== existing.plugin) {
        problems.push({
          plugin: plugin.id,
          extension: entry.extensionId,
          message: `clashes with ${existing.extensionId}, which is kept (declare \`overrides: "${existing.plugin}"\` to replace it)`,
        });
        return;
      }
      if (!plugin.requires?.plugins?.[existing.plugin]) {
        problems.push({
          plugin: plugin.id,
          extension: entry.extensionId,
          message: `overrides ${existing.plugin} without requiring it; ${existing.extensionId} is kept`,
        });
        return;
      }
      map.set(k, entry);
    };
    if (e.kind === "layout") {
      if (e.path !== undefined) place(byKind.get("layout")!, e.path);
      if (e.itemType !== undefined) place(typeLayouts, e.itemType);
    } else {
      place(byKind.get(e.kind)!, key);
    }
  };

  for (const plugin of accepted) {
    addWords(plugin.id, plugin.locales);
    for (const e of plugin.extensions) add(plugin, e, false);
  }
  if (options.app) {
    const app: PartonPlugin = {
      id: APP_PLUGIN_ID,
      version: options.uiVersion,
      extensions: options.app.extensions,
    };
    for (const e of app.extensions) add(app, e, true);
    // the app's words go over any namespace: { lang: { ns: words } }
    for (const [lang, namespaces] of Object.entries(
      options.app.locales ?? {},
    )) {
      for (const [ns, words] of Object.entries(namespaces)) {
        addWords(ns, { [lang]: words });
      }
    }
  }

  const values = <E extends Extension>(kind: ExtensionKind) =>
    [...byKind.get(kind)!.values()] as unknown as Entry<E>[];
  const byOrder = (
    a: Entry & { order?: number },
    b: Entry & { order?: number },
  ) =>
    (a.order ?? 0) - (b.order ?? 0) ||
    (a.extensionId < b.extensionId
      ? -1
      : a.extensionId > b.extensionId
        ? 1
        : 0);

  const slots: Registry["slots"] = new Map();
  for (const s of values<Extract<Extension, { kind: "slot" }>>("slot")) {
    slots.set(s.slot, [...(slots.get(s.slot) ?? []), s]);
  }
  for (const list of slots.values()) list.sort(byOrder);

  const layouts = byKind.get("layout")! as Registry["layouts"];
  return {
    plugins: accepted,
    layouts,
    // a layout registered for both a path and a type is one entry: keep the
    // type map pointing at what won its own key
    layoutsByType: typeLayouts as Registry["layoutsByType"],
    sublayouts: byKind.get("sublayout")! as Registry["sublayouts"],
    slots,
    // react-router ranks routes by specificity itself
    routes:
      values<Extract<Extension, { kind: "route" }>>("route").sort(byOrder),
    nav: values<Extract<Extension, { kind: "nav" }>>("nav").sort(byOrder),
    fieldControls: byKind.get("field-control")! as Registry["fieldControls"],
    providers:
      values<Extract<Extension, { kind: "provider" }>>("provider").sort(
        byOrder,
      ),
    locales,
    problems,
  };
}
