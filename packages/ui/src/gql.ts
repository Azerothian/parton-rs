import { Kind, parse, print, type DocumentNode } from "graphql";

const cache = new Map<string, DocumentNode>();
/** keeps the cache from growing without end (documents built at run time) */
const CACHE_LIMIT = 1000;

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
  } else {
    const fragments = new Map<string, string>();
    text = strings.reduce((out, s, i) => {
      if (i >= values.length) return out + s;
      const v = values[i];
      if (isDocument(v)) {
        for (const d of v.definitions) {
          const name =
            d.kind === Kind.FRAGMENT_DEFINITION ? d.name.value : print(d);
          if (!fragments.has(name)) fragments.set(name, print(d));
        }
        return out + s;
      }
      return out + s + String(v);
    }, "");
    if (fragments.size > 0) text += "\n" + [...fragments.values()].join("\n");
  }
  let doc = cache.get(text);
  if (!doc) {
    doc = parse(text);
    if (cache.size >= CACHE_LIMIT) cache.delete(cache.keys().next().value!);
    cache.set(text, doc);
  }
  return doc;
}
