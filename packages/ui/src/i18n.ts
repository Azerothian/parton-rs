/**
 * Words by language, namespace and key. Each plugin's words are its own
 * namespace (its id); this package's own are `parton`. A key is looked up
 * in the language, then its base (`en-AU` → `en`), then `en`, then the
 * package's defaults, then shown as is. `{name}` in a word is replaced by
 * `values.name`.
 */
import type { Registry } from "./plugins/types";

/** The namespace of this package's own words. */
export const PARTON_NS = "parton";

/** This package's words, in English (an app's `locales` can replace any). */
export const partonWords: Record<string, string> = {
  loading: "Loading",
  notFound: "404: Not Found",
  error: "Error! {message}",
};

export type Translate = (
  key: string,
  values?: Record<string, unknown>,
) => string;

function fill(word: string, values?: Record<string, unknown>): string {
  if (!values) return word;
  return word.replace(/\{(\w+)\}/g, (m, k: string) =>
    k in values ? String(values[k]) : m,
  );
}

/** The languages tried for `locale`, in order. */
export function fallbacks(locale: string): string[] {
  const out = [locale];
  const base = locale.split("-")[0]!;
  if (base !== locale) out.push(base);
  if (!out.includes("en")) out.push("en");
  return out;
}

/** One word (see the module comment). */
export function translate(
  locales: Registry["locales"],
  locale: string,
  ns: string,
  key: string,
  values?: Record<string, unknown>,
): string {
  for (const lang of fallbacks(locale)) {
    const word = locales.get(lang)?.get(ns)?.[key];
    if (word !== undefined) return fill(word, values);
  }
  if (ns === PARTON_NS && key in partonWords)
    return fill(partonWords[key]!, values);
  return fill(key, values);
}
