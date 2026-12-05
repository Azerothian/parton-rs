import { parse, type DocumentNode } from "graphql";

const cache = new Map<string, DocumentNode>();

/**
 * Parses a GraphQL document once per text, so the same text is the same
 * `DocumentNode` (the data layer caches its cleaned form per document).
 */
export function gql(
  strings: TemplateStringsArray | string,
  ...values: unknown[]
): DocumentNode {
  const text =
    typeof strings === "string"
      ? strings
      : strings.reduce(
          (out, s, i) => out + s + (i < values.length ? String(values[i]) : ""),
          "",
        );
  let doc = cache.get(text);
  if (!doc) {
    doc = parse(text);
    cache.set(text, doc);
  }
  return doc;
}
