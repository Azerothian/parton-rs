/**
 * Words by language, namespace and key. Each plugin's words are its own
 * namespace (its id); this package's own are `parton`. A key is looked up
 * in the language, then its base (`en-AU` → `en`), then `en`, then the
 * package's defaults, then shown as is. `{name}` in a word is replaced by
 * `values.name`.
 *
 * Plurals: when `values.count` is a number, each language is first asked
 * for `<key>_<category>` (the language's plural category for the count:
 * `zero`, `one`, `two`, `few`, `many`, `other`), then `<key>_other`, then
 * `<key>`: `{ items_one: "{count} item", items_other: "{count} items" }`.
 */
import type { Registry } from "./plugins/types";

/** The namespace of this package's own words. */
export const PARTON_NS = "parton";

/** This package's words, in English (an app's `locales` can replace any). */
export const partonWords: Record<string, string> = {
  loading: "Loading",
  notFound: "404: Not Found",
  error: "Error! {message}",
  empty: "Nothing here yet",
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

const rules = new Map<string, Intl.PluralRules | null>();
function pluralRules(lang: string): Intl.PluralRules | null {
  let r = rules.get(lang);
  if (r === undefined) {
    try {
      r = new Intl.PluralRules(lang);
    } catch {
      r = null;
    }
    rules.set(lang, r);
  }
  return r;
}

/** The keys tried for `key` in `lang`, most specific first. */
function keysFor(lang: string, key: string, count: unknown): string[] {
  if (typeof count !== "number" || !Number.isFinite(count)) return [key];
  const category = pluralRules(lang)?.select(count) ?? "other";
  return category === "other"
    ? [`${key}_other`, key]
    : [`${key}_${category}`, `${key}_other`, key];
}

/** One word (see the module comment). */
export function translate(
  locales: Registry["locales"],
  locale: string,
  ns: string,
  key: string,
  values?: Record<string, unknown>,
): string {
  const count = values?.count;
  for (const lang of fallbacks(locale)) {
    const words = locales.get(lang)?.get(ns);
    if (!words) continue;
    for (const k of keysFor(lang, key, count)) {
      if (Object.hasOwn(words, k)) return fill(words[k]!, values);
    }
  }
  if (ns === PARTON_NS) {
    for (const k of keysFor("en", key, count)) {
      if (Object.hasOwn(partonWords, k)) return fill(partonWords[k]!, values);
    }
  }
  return fill(key, values);
}
