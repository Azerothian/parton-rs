/**
 * The modules the app shares with plugins it imports at run time. A plugin
 * built with `@parton/ui/vite` reads each of these from
 * `globalThis.__PARTON_SHARED__` instead of bundling its own copy, so there
 * is one React (hooks work), one router and one `@parton/ui` (its contexts).
 */
import * as React from "react";
import * as ReactDOM from "react-dom";
import * as jsxRuntime from "react/jsx-runtime";
import * as jsxDevRuntime from "react/jsx-dev-runtime";
import * as ReactRouterDom from "react-router-dom";
import * as ReactQuery from "@tanstack/react-query";
import * as GraphQL from "graphql";
// the package's own entry: a plugin's `@parton/ui` is the app's
import * as PartonUI from "../index";
import { SHARED_GLOBAL } from "./loader";

/** The specifiers `@parton/ui/vite` maps to the shared modules. */
export const SHARED_SPECIFIERS = [
  "react",
  "react-dom",
  "react/jsx-runtime",
  "react/jsx-dev-runtime",
  "react-router-dom",
  "@tanstack/react-query",
  "graphql",
  "@parton/ui",
] as const;

export type SharedSpecifier = (typeof SHARED_SPECIFIERS)[number];

/** This app's copies of the shared modules. */
export function sharedModules(): Record<SharedSpecifier, unknown> {
  return {
    react: React,
    "react-dom": ReactDOM,
    "react/jsx-runtime": jsxRuntime,
    "react/jsx-dev-runtime": jsxDevRuntime,
    "react-router-dom": ReactRouterDom,
    "@tanstack/react-query": ReactQuery,
    graphql: GraphQL,
    "@parton/ui": PartonUI,
  };
}

/**
 * Puts the shared modules on `globalThis.__PARTON_SHARED__` (the config
 * manager does this before it imports a plugin URL). `extra` adds modules of
 * the app's own (e.g. a design system) under the specifiers its plugins
 * import them by; those plugins list them in `@parton/ui/vite`'s `shared`.
 */
export function installShared(extra: Record<string, unknown> = {}) {
  const g = globalThis as Record<string, unknown>;
  g[SHARED_GLOBAL] = {
    ...(g[SHARED_GLOBAL] as Record<string, unknown> | undefined),
    ...sharedModules(),
    ...extra,
  };
}
