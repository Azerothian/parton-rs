import type React from "react";
import type { JtdMinRoot } from "../jtd";
import type { CurrentUser } from "../logic/user";
import type { Page } from "../logic/page";

/** A component, or a `React.lazy` one. */
export type Lazyish<P> =
  React.ComponentType<P> | React.LazyExoticComponent<React.ComponentType<P>>;

/** What a `needs` check sees. */
export interface NeedsContext {
  /** the signed-in user (`undefined`: anonymous, or no `AuthManager`) */
  user: CurrentUser | undefined;
  /** the caller's role's schema */
  schema: JtdMinRoot;
  /**
   * Whether the role's schema has a field, as `<operation>.<field>.<field>…`
   * (refs followed), e.g. `"mutation.models.Item.create"` or
   * `"query.classMethods.User.getCurrentUser"`. The server is still the
   * authority: a gate only hides what the role could not use anyway.
   */
  has: (path: string) => boolean;
}

/** Shows an extension only when it returns true (a throw counts as false). */
export type Needs = (ctx: NeedsContext) => boolean;

interface Common {
  /** show this only when it holds */
  needs?: Needs;
  /**
   * Replace another plugin's extension of the same kind and key. That
   * plugin must be in this plugin's `requires.plugins`.
   */
  overrides?: string;
}

/** Props a layout gets: its own `layout.props`. */
export type LayoutProps = Record<string, unknown>;

/** Renders a page: chosen by the page's `values.layout` path, else by its item `type`. */
export interface LayoutExtension extends Common {
  kind: "layout";
  /** the `values.layout` path this renders (e.g. `/layouts/main`) */
  path?: string;
  /** the item type this renders when the page names no layout this registry has */
  itemType?: string;
  component: Lazyish<any>;
}

/** Renders a page's sublayout in a `Placeholder`, by its path. */
export interface SublayoutExtension extends Common {
  kind: "sublayout";
  path: string;
  component: Lazyish<any>;
}

/** Props of a slot entry: what the `Slot` was given, plus the page. */
export interface SlotProps {
  page: Page | undefined;
  [key: string]: unknown;
}

/** One entry in a named `Slot` (e.g. a header widget). */
export interface SlotExtension extends Common {
  kind: "slot";
  slot: string;
  /** the entry's name in the slot (unique per plugin; the key overrides use) */
  name: string;
  order?: number;
  component: Lazyish<SlotProps>;
}

/** An app route rendered instead of a CMS page (e.g. `/login`). */
export interface RouteExtension extends Common {
  kind: "route";
  /** a react-router path pattern */
  path: string;
  component: Lazyish<any>;
}

/** One navigation entry (see `useNav`). */
export interface NavExtension extends Common {
  kind: "nav";
  id: string;
  /** a key in the plugin's locale namespace (shown as is when it has none) */
  title: string;
  to: string;
  order?: number;
  /** the `id` of the entry this one sits under */
  parent?: string;
  /** a free-form hint (an icon name, a group) */
  meta?: Record<string, unknown>;
}

/** Props a field control gets. */
export interface FieldControlProps<V = unknown> {
  id: string;
  name: string;
  label: string;
  value: V;
  onChange: (value: V) => void;
  onBlur?: () => void;
  error?: string;
  readOnly: boolean;
  required: boolean;
}

/** Renders a form field (see `useFieldControl`): keyed by a JTD type (`st`, `b`, `i32`, …) or `<plugin>/<name>`. */
export interface FieldControlExtension extends Common {
  kind: "field-control";
  control: string;
  component: Lazyish<FieldControlProps<any>>;
}

/** Props a provider gets: what it wraps. */
export interface ProviderProps {
  children?: React.ReactNode;
}

/**
 * Wraps the app's pages (inside the router, above the routes), e.g. a theme,
 * tooltip, toast or text provider. Providers nest by `order`, the lowest
 * outermost; a plain component (not lazy), since every page waits on it.
 */
export interface ProviderExtension extends Common {
  kind: "provider";
  /** the provider's name (unique per plugin; the key overrides use) */
  name: string;
  order?: number;
  component: React.ComponentType<ProviderProps>;
}

export type Extension =
  | LayoutExtension
  | SublayoutExtension
  | SlotExtension
  | RouteExtension
  | NavExtension
  | FieldControlExtension
  | ProviderExtension;

export type ExtensionKind = Extension["kind"];

export interface Requires {
  /** a semver range `@parton/ui`'s version must be in */
  ui?: string;
  /** plugin id → semver range its version must be in */
  plugins?: Record<string, string>;
}

/** Words per language, then key. */
export type Locales = Record<string, Record<string, string>>;

export interface PartonPlugin {
  /** `[A-Za-z_][A-Za-z0-9_-]*`; also the plugin's locale namespace */
  id: string;
  version: string;
  requires?: Requires;
  locales?: Locales;
  extensions: Extension[];
}

/** A registered extension, with the plugin it came from. */
export type Entry<E extends Extension = Extension> = E & {
  plugin: string;
  /** `<kind>:<plugin>/<key>` */
  extensionId: string;
};

export interface Problem {
  plugin: string;
  /** the extension, when it is about one */
  extension?: string;
  message: string;
}

export interface Registry {
  /** the plugins kept, dependencies first */
  plugins: PartonPlugin[];
  layouts: Map<string, Entry<LayoutExtension>>;
  layoutsByType: Map<string, Entry<LayoutExtension>>;
  sublayouts: Map<string, Entry<SublayoutExtension>>;
  /** slot name → entries, by `order` then id */
  slots: Map<string, Entry<SlotExtension>[]>;
  routes: Entry<RouteExtension>[];
  nav: Entry<NavExtension>[];
  fieldControls: Map<string, Entry<FieldControlExtension>>;
  /** providers, outermost first (by `order`, then id) */
  providers: Entry<ProviderExtension>[];
  /** language → namespace (plugin id) → words */
  locales: Map<string, Map<string, Record<string, string>>>;
  /** what was refused or dropped, and why */
  problems: Problem[];
}
