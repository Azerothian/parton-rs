import React, {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { Default404 } from "../controls/f404";
import { DefaultLoader } from "../controls/loader";
import { DefaultEmpty } from "../controls/empty";
import {
  createPartonClient,
  endpointDefaults,
  type PartonClient,
  type PartonEndpoint,
} from "../client";
import type { JtdMinRoot } from "../jtd";
import { buildRegistry, type AppLocales } from "../plugins/registry";
import type {
  Extension,
  Lazyish,
  PartonPlugin,
  Problem,
  Registry,
} from "../plugins/types";
import type { ExtensionErrorInfo } from "../controls/boundary";
import { allLoaded, loadPlugins, type PluginSource } from "../plugins/loader";
import { installShared } from "../plugins/shared";
import { PARTON_NS, translate } from "../i18n";
import { PARTON_UI_VERSION } from "../version";

export type LayoutCollection = Record<string, Lazyish<any>>;

export interface PartonUIConfigGraphQL {
  /** a schema to start with (skips the first fetch), e.g. from SSR */
  jtdSchema: JtdMinRoot | undefined;
}

export interface PartonUIControls {
  F404: React.ComponentType<Record<string, unknown>>;
  Loader: React.ComponentType<Record<string, unknown>>;
  /** a list or page with nothing in it (`Empty`; default: the `empty` word) */
  Empty: React.ComponentType<Record<string, unknown>>;
  /**
   * Shown when the schema or the page cannot be loaded, and in place of an
   * extension that threw (default: the message). `retry` is given when
   * trying again may help.
   */
  Error?: React.ComponentType<{
    error: Error;
    retry?: () => void;
    [key: string]: unknown;
  }>;
}

export interface PartonUIConfig {
  endpoint: PartonEndpoint;
  controls: PartonUIControls;
  /** item `values.sublayouts[].path` → component (the app's; over any plugin's) */
  sublayouts: LayoutCollection;
  /** item `values.layout` (path) → component (the app's; over any plugin's) */
  layouts: LayoutCollection;
  graphql: PartonUIConfigGraphQL;
  /**
   * Plugins (layouts, sublayouts, slots, routes, nav, field controls,
   * words): each a plugin, a function importing one (`() =>
   * import("./news")`), or `{url}`, an ES module imported at run time
   */
  plugins: PluginSource[];
  /** manifest URLs (`plugins.json`) whose plugins are imported at run time */
  pluginManifests: string[];
  /** origins plugin modules and manifests may come from besides the page's own (`"*"`: any) */
  pluginOrigins: string[];
  /** ms each plugin source may take to load (default 10000) */
  pluginTimeout: number;
  /** wait for the plugins before rendering (default true: a deep link to a plugin's route works) */
  awaitPlugins: boolean;
  /** modules of the app's own shared with plugins (see `installShared`) */
  shared: Record<string, unknown>;
  /** imports a plugin module URL (default: `import()`) */
  importPlugin: ((url: string) => Promise<unknown>) | undefined;
  /** the language words are looked up in first (default: the browser's, else `en`) */
  locale: string;
  /** the app's words: language → namespace (a plugin id, or `parton`) → key → word */
  locales: AppLocales;
  /** an extension threw (default: `console.error`) */
  onError: (error: Error, info: ExtensionErrorInfo) => void;
  /** plugins not loaded, or plugins and extensions the registry refused (default: `console.warn`) */
  onProblems: (problems: Problem[]) => void;
}

/** What the managers, hooks and controls read. */
export interface PartonUIContextValue extends PartonUIConfig {
  client: PartonClient;
  /** what the plugins and the app's maps registered */
  registry: Registry;
  /** plugins are still loading (only with `awaitPlugins: false`) */
  pluginsLoading: boolean;
  /**
   * Start loading the plugins again (e.g. after a login, when a manifest
   * depends on the role); the ones loaded stay until the new ones are in.
   */
  reloadPlugins: () => void;
  /** bumps each time the schema is reloaded (part of every query key) */
  schemaVersion: number;
  /** reload the caller's schema (the role may have changed) and drop cached data */
  reloadSchema: () => Promise<void>;
}

export interface PartonUIConfigInput {
  endpoint?: Partial<PartonEndpoint>;
  controls?: Partial<PartonUIControls>;
  sublayouts?: LayoutCollection;
  layouts?: LayoutCollection;
  graphql?: Partial<PartonUIConfigGraphQL>;
  plugins?: PluginSource[];
  /** one manifest URL or several */
  pluginManifests?: string | string[];
  pluginOrigins?: string[];
  pluginTimeout?: number;
  awaitPlugins?: boolean;
  shared?: Record<string, unknown>;
  importPlugin?: (url: string) => Promise<unknown>;
  locale?: string;
  locales?: AppLocales;
  onError?: PartonUIConfig["onError"];
  onProblems?: PartonUIConfig["onProblems"];
}

function browserLocale(): string {
  return (typeof navigator !== "undefined" && navigator.language) || "en";
}

export const configDefaults: PartonUIConfig = {
  endpoint: endpointDefaults,
  sublayouts: {},
  layouts: {},
  controls: {
    F404: Default404,
    Loader: DefaultLoader,
    Empty: DefaultEmpty,
  },
  graphql: {
    jtdSchema: undefined,
  },
  plugins: [],
  pluginManifests: [],
  pluginOrigins: [],
  pluginTimeout: 10_000,
  awaitPlugins: true,
  shared: {},
  importPlugin: undefined,
  locale: "en",
  locales: {},
  onError: (error, info) =>
    console.error(
      `@parton/ui: ${info.extension ?? info.plugin ?? "a component"} threw`,
      error,
    ),
  onProblems: (problems) => {
    for (const p of problems) {
      console.warn(
        `@parton/ui plugin ${p.plugin}${p.extension ? ` (${p.extension})` : ""}: ${p.message}`,
      );
    }
  },
};

/** The defaults with `input` on top (nested objects merged). */
export function resolveConfig(input: PartonUIConfigInput = {}): PartonUIConfig {
  return {
    endpoint: { ...configDefaults.endpoint, ...input.endpoint },
    controls: { ...configDefaults.controls, ...input.controls },
    sublayouts: { ...configDefaults.sublayouts, ...input.sublayouts },
    layouts: { ...configDefaults.layouts, ...input.layouts },
    graphql: { ...configDefaults.graphql, ...input.graphql },
    plugins: input.plugins ?? configDefaults.plugins,
    pluginManifests:
      input.pluginManifests === undefined
        ? configDefaults.pluginManifests
        : ([] as string[]).concat(input.pluginManifests),
    pluginOrigins: input.pluginOrigins ?? configDefaults.pluginOrigins,
    pluginTimeout: input.pluginTimeout ?? configDefaults.pluginTimeout,
    awaitPlugins: input.awaitPlugins ?? configDefaults.awaitPlugins,
    shared: input.shared ?? configDefaults.shared,
    importPlugin: input.importPlugin ?? configDefaults.importPlugin,
    locale: input.locale ?? browserLocale(),
    locales: input.locales ?? configDefaults.locales,
    onError: input.onError ?? configDefaults.onError,
    onProblems: input.onProblems ?? configDefaults.onProblems,
  };
}

/** The app's `layouts` / `sublayouts` maps as extensions of the `app` plugin. */
function appExtensions(config: PartonUIConfig): Extension[] {
  return [
    ...Object.entries(config.layouts).map(([path, component]): Extension => ({
      kind: "layout",
      path,
      component,
    })),
    ...Object.entries(config.sublayouts).map(
      ([path, component]): Extension => ({
        kind: "sublayout",
        path,
        component,
      }),
    ),
  ];
}

/**
 * The registry for a resolved config and its loaded plugins (default: the
 * config's plugins that are plugins already).
 */
export function registryFor(
  config: PartonUIConfig,
  plugins: PartonPlugin[] = config.plugins.filter((p): p is PartonPlugin =>
    allLoaded([p]),
  ),
): Registry {
  return buildRegistry(plugins, {
    uiVersion: PARTON_UI_VERSION,
    app: { extensions: appExtensions(config), locales: config.locales },
  });
}

// built on first use, so importing the package creates nothing
let defaults: { client: PartonClient; registry: Registry } | undefined;
const lazyDefaults = () =>
  (defaults ??= {
    client: createPartonClient(configDefaults.endpoint),
    registry: registryFor(configDefaults),
  });

const defaultContext: PartonUIContextValue = {
  ...configDefaults,
  get client() {
    return lazyDefaults().client;
  },
  get registry() {
    return lazyDefaults().registry;
  },
  pluginsLoading: false,
  reloadPlugins: () => {},
  schemaVersion: 0,
  reloadSchema: async () => {},
};

export const PartonUIConfigContext =
  React.createContext<PartonUIContextValue>(defaultContext);
export const PartonUIProvider = PartonUIConfigContext.Provider;
export const PartonUIConsumer = PartonUIConfigContext.Consumer;

export interface PartonUIConfigManagerProps {
  config?: PartonUIConfigInput;
  /** a QueryClient of your own (default: one per manager) */
  queryClient?: QueryClient;
  /** a fetch of your own (tests, SSR) */
  fetch?: typeof fetch;
  children?: React.ReactNode;
}

export function DefaultError({ error }: { error: Error; retry?: () => void }) {
  const ui = usePartonUIConfig();
  return (
    <>
      {translate(ui.registry.locales, ui.locale, PARTON_NS, "error", {
        message: error.message,
      })}
    </>
  );
}

function sameShallow(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  if (Array.isArray(a) && Array.isArray(b)) {
    return a.length === b.length && a.every((v, i) => Object.is(v, b[i]));
  }
  if (!a || !b || typeof a !== "object" || typeof b !== "object") return false;
  if (Object.getPrototypeOf(a) !== Object.prototype) return false;
  const ka = Object.keys(a);
  const kb = Object.keys(b);
  return (
    ka.length === kb.length &&
    ka.every((k) =>
      Object.is(
        (a as Record<string, unknown>)[k],
        (b as Record<string, unknown>)[k],
      ),
    )
  );
}

/**
 * `input` as of the last render whose config differed: each top-level
 * field compared one level deep, so a config written inline (a new object
 * each render, the same components and values) is not a new config.
 */
function useStableInput(input: PartonUIConfigInput | undefined) {
  const ref = useRef(input);
  const prev = ref.current;
  const same =
    prev === input ||
    (!!prev &&
      !!input &&
      sameShallow(Object.keys(prev).sort(), Object.keys(input).sort()) &&
      Object.keys(input).every((k) =>
        sameShallow(
          (prev as Record<string, unknown>)[k],
          (input as Record<string, unknown>)[k],
        ),
      ));
  if (!same) ref.current = input;
  return ref.current;
}

/**
 * Loads the caller's schema (`/gqljdt.api`), then renders its children with
 * the config, the registry, the client and a QueryClient. Shows
 * `controls.Loader` until the schema is in, `controls.Error` if it fails.
 */
export default function PartonUIConfigManager(
  props: PartonUIConfigManagerProps,
) {
  const { fetch: fetchImpl } = props;
  const input = useStableInput(props.config);
  const config = useMemo(() => resolveConfig(input), [input]);
  const loaded = usePlugins(config, fetchImpl);
  const registry = useMemo(
    () => registryFor(config, loaded.plugins),
    // only what the registry is built from
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [loaded.plugins, config.layouts, config.sublayouts, config.locales],
  );
  useEffect(() => {
    if (registry.problems.length > 0) config.onProblems(registry.problems);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [registry]);
  const endpointKey = JSON.stringify(config.endpoint);
  const client = useMemo(
    () => createPartonClient(config.endpoint, fetchImpl),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [endpointKey, fetchImpl],
  );
  const [queryClient] = useState(() => props.queryClient ?? new QueryClient());
  const [schema, setSchema] = useState<JtdMinRoot | undefined>(
    input?.graphql?.jtdSchema,
  );
  const [schemaVersion, setSchemaVersion] = useState(0);
  const [error, setError] = useState<Error | undefined>();

  const reloadSchema = useCallback(async () => {
    try {
      const next = await client.fetchSchema();
      setError(undefined);
      setSchema(next);
      setSchemaVersion((v) => v + 1);
      queryClient.removeQueries({ queryKey: ["parton"] });
    } catch (e) {
      setError(e instanceof Error ? e : new Error(String(e)));
    }
  }, [client, queryClient]);

  useEffect(() => {
    if (input?.graphql?.jtdSchema) return;
    let live = true;
    client
      .fetchSchema()
      .then((s) => {
        if (live) {
          setError(undefined);
          setSchema(s);
        }
      })
      .catch((e: unknown) => {
        if (live) setError(e instanceof Error ? e : new Error(String(e)));
      });
    return () => {
      live = false;
    };
  }, [client, input?.graphql?.jtdSchema]);

  const value = useMemo<PartonUIContextValue>(
    () => ({
      ...config,
      graphql: { ...config.graphql, jtdSchema: schema },
      client,
      registry,
      pluginsLoading: loaded.loading,
      reloadPlugins: loaded.reload,
      schemaVersion,
      reloadSchema,
    }),
    [
      config,
      schema,
      client,
      registry,
      loaded.loading,
      loaded.reload,
      schemaVersion,
      reloadSchema,
    ],
  );

  const { Loader, Error: ErrorControl = DefaultError } = config.controls;
  return (
    <QueryClientProvider client={queryClient}>
      <PartonUIProvider value={value}>
        {schema && !(loaded.loading && config.awaitPlugins) ? (
          props.children
        ) : error ? (
          <ErrorControl error={error} retry={() => void reloadSchema()} />
        ) : (
          <Loader />
        )}
      </PartonUIProvider>
    </QueryClientProvider>
  );
}

/**
 * The config's plugins, loaded: at once when they are all plugins already
 * (no manifests), else imported (`loadPlugins`), its problems told to
 * `onProblems`.
 */
function usePlugins(config: PartonUIConfig, fetchImpl?: typeof fetch) {
  const sync = allLoaded(config.plugins) && config.pluginManifests.length === 0;
  const [state, setState] = useState<{ plugins: PartonPlugin[] }>();
  const [generation, setGeneration] = useState(0);
  const credentials = config.endpoint.options?.credentials;

  useEffect(() => {
    if (sync) return;
    let live = true;
    installShared(config.shared);
    void loadPlugins(config.plugins, {
      manifests: config.pluginManifests,
      fetch: fetchImpl,
      init: credentials ? { credentials } : undefined,
      origins: config.pluginOrigins,
      timeout: config.pluginTimeout,
      importer: config.importPlugin,
    }).then(({ plugins, problems }) => {
      if (!live) return;
      if (problems.length > 0) config.onProblems(problems);
      setState({ plugins });
    });
    return () => {
      live = false;
    };
    // the plugin fields only (a new config object with the same ones loads nothing)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [
    sync,
    config.plugins,
    config.pluginManifests.join("\n"),
    config.pluginOrigins.join("\n"),
    config.pluginTimeout,
    config.shared,
    config.importPlugin,
    credentials,
    fetchImpl,
    generation,
  ]);

  const reload = useCallback(() => {
    setGeneration((g) => g + 1);
  }, []);

  const staticPlugins = config.plugins as PartonPlugin[];
  return useMemo(
    () =>
      sync
        ? { plugins: staticPlugins, loading: false, reload }
        : {
            plugins: state?.plugins ?? [],
            // the first load (a reload keeps the plugins it had meanwhile)
            loading: state === undefined,
            reload,
          },
    [sync, staticPlugins, state, reload],
  );
}

export function usePartonUIConfig() {
  return React.useContext(PartonUIConfigContext);
}
