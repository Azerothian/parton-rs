import React, { Suspense, useCallback, useMemo } from "react";
import { usePartonUIConfig, DefaultError } from "../managers/config";
import { useAuth } from "../managers/auth";
import { ExtensionBoundary } from "../controls/boundary";
import Loader from "../controls/loader";
import { translate, type Translate } from "../i18n";
import { holds, needsContext } from "./gate";
import type {
  Entry,
  Extension,
  FieldControlExtension,
  NavExtension,
  NeedsContext,
  Registry,
} from "./types";

/** What the plugins and the app's maps registered. */
export function useRegistry(): Registry {
  return usePartonUIConfig().registry;
}

/** Words in namespace `ns` (a plugin id, or `parton`), in the config's locale. */
export function useT(ns: string): Translate {
  const { registry, locale } = usePartonUIConfig();
  return useCallback(
    (key, values) => translate(registry.locales, locale, ns, key, values),
    [registry, locale, ns],
  );
}

/** What `needs` checks see: the user (inside an `AuthManager`) and the role's schema. */
export function useNeedsContext(): NeedsContext | undefined {
  const { graphql } = usePartonUIConfig();
  const { user } = useAuth();
  const schema = graphql.jtdSchema;
  return useMemo(
    () => (schema ? needsContext(schema, user) : undefined),
    [schema, user],
  );
}

/** A filter keeping the extensions whose `needs` hold (none hold before the schema is in, except those without `needs`). */
export function useGate(): <E extends Extension>(e: E) => boolean {
  const ctx = useNeedsContext();
  return useCallback((e) => (ctx ? holds(e.needs, ctx) : !e.needs), [ctx]);
}

export interface NavEntry {
  id: string;
  plugin: string;
  /** the title, in the plugin's words */
  title: string;
  to: string;
  meta?: Record<string, unknown>;
  children: NavEntry[];
}

/**
 * The `nav` extensions whose `needs` hold, as a tree (by `parent`), each
 * level by `order` then id. An entry whose parent is hidden or missing is
 * left out.
 */
export function useNav(): NavEntry[] {
  const { registry, locale } = usePartonUIConfig();
  const gate = useGate();
  return useMemo(() => {
    const byParent = new Map<string | undefined, Entry<NavExtension>[]>();
    for (const e of registry.nav) {
      if (!gate(e)) continue;
      let list = byParent.get(e.parent);
      if (!list) {
        list = [];
        byParent.set(e.parent, list);
      }
      list.push(e);
    }
    const make = (e: Entry<NavExtension>): NavEntry => ({
      id: e.id,
      plugin: e.plugin,
      title: translate(registry.locales, locale, e.plugin, e.title),
      to: e.to,
      ...(e.meta ? { meta: e.meta } : {}),
      children: (byParent.get(e.id) ?? []).map(make),
    });
    return (byParent.get(undefined) ?? []).map(make);
  }, [registry, locale, gate]);
}

/** The field control registered for `control` (a JTD type or `<plugin>/<name>`), if its `needs` hold. */
export function useFieldControl(
  control: string,
): Entry<FieldControlExtension> | undefined {
  const { registry } = usePartonUIConfig();
  const gate = useGate();
  const e = registry.fieldControls.get(control);
  return e && gate(e) ? e : undefined;
}

export interface RenderExtensionProps {
  entry: Entry<Extension & { component: unknown }>;
  /** a change of this clears a caught error (e.g. the page's path) */
  resetKey?: unknown;
  props?: Record<string, unknown>;
}

/**
 * One extension's component, in its own error boundary (`controls.Error`
 * in its place, `onError` told) and `Suspense` (`controls.Loader`).
 */
export function RenderExtension({
  entry,
  resetKey,
  props,
}: RenderExtensionProps) {
  const { controls, onError } = usePartonUIConfig();
  const ErrorControl = controls.Error ?? DefaultError;
  const Component = entry.component as React.ComponentType<
    Record<string, unknown>
  >;
  return (
    <ExtensionBoundary
      info={{ plugin: entry.plugin, extension: entry.extensionId }}
      resetKey={resetKey}
      onError={onError}
      fallback={(error) => <ErrorControl error={error} />}
    >
      <Suspense fallback={<Loader />}>
        <Component {...props} />
      </Suspense>
    </ExtensionBoundary>
  );
}
