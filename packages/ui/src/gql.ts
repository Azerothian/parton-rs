import { Kind, parse, print, type DocumentNode } from "graphql";

const cache = new Map<string, DocumentNode>();
const staticTemplates = new WeakMap<TemplateStringsArray, DocumentNode>();
const printedDocs = new WeakMap<DocumentNode, string>();
/** keeps the cache from growing without end (documents built at run time) */
const CACHE_LIMIT = 1000;

/** Print a GraphQL document, cached per `DocumentNode` identity. */
export function printDoc(doc: DocumentNode): string {
  let text = printedDocs.get(doc);
  if (text === undefined) {
    text = print(doc);
    printedDocs.set(doc, text);
  }
  return text;
}

const isDocument = (v: unknown): v is DocumentNode =>
  !!v &&
  typeof v === "object" &&
  (v as { kind?: unknown }).kind === Kind.DOCUMENT;

/**
 * Parses a GraphQL document once per text, so the same text is the same
 * `DocumentNode` (the data layer caches its cleaned form per document).
 *
 * A `DocumentNode` interpolated (`${UserFields}`) adds its fragment
 * definitions to the document (once each, by name) and nothing in place,
 * so it can be written where the fragment is spread or after the query.
 */
export function gql(
  strings: TemplateStringsArray | string,
  ...values: unknown[]
): DocumentNode {
  let text: string;
  if (typeof strings === "string") {
    text = strings;
  } else if (values.length === 0) {
    const fast = staticTemplates.get(strings);
    if (fast) return fast;
    text = strings[0] ?? "";
  } else {
    const fragments = new Map<string, string>();
    text = strings.reduce((out, s, i) => {
      if (i >= values.length) return out + s;
      const v = values[i];
      if (isDocument(v)) {
        for (const d of v.definitions) {
          if (d.kind === Kind.FRAGMENT_DEFINITION) {
            const name = d.name.value;
            if (!fragments.has(name)) fragments.set(name, print(d));
          } else {
            const printed = print(d);
            if (!fragments.has(printed)) fragments.set(printed, printed);
          }
        }
        return out + s;
      }
      return out + s + String(v);
    }, "");
    if (fragments.size > 0) text += "\n" + [...fragments.values()].join("\n");
  }
  let doc = cache.get(text);
  if (doc) {
    // Refresh recency (true LRU) so hot documents are not evicted first.
    cache.delete(text);
    cache.set(text, doc);
  } else {
    doc = parse(text);
    if (cache.size >= CACHE_LIMIT) cache.delete(cache.keys().next().value!);
    cache.set(text, doc);
  }
  if (typeof strings !== "string" && values.length === 0) {
    staticTemplates.set(strings, doc);
  }
  return doc;
}
