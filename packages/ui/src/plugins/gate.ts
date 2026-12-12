import { resolve, typeByName, type JtdMinRoot } from "../jtd";
import type { Needs, NeedsContext } from "./types";
import type { CurrentUser } from "../logic/user";

const schemaHasCache = new WeakMap<JtdMinRoot, Map<string, boolean>>();

/**
 * Whether `schema` has `path`: `<operation>.<field>.<field>…`, following
 * each field's type (e.g. `"mutation.models.Item.create"`).
 */
export function schemaHas(schema: JtdMinRoot, path: string): boolean {
  let cache = schemaHasCache.get(schema);
  if (cache) {
    const hit = cache.get(path);
    if (hit !== undefined) return hit;
  } else {
    cache = new Map();
    schemaHasCache.set(schema, cache);
  }
  const [op, ...fields] = path.split(".");
  let ok = false;
  if (op === "query" || op === "mutation" || op === "subscription") {
    const rootName = schema.md?.[op];
    if (rootName && fields.length > 0) {
      let cur = typeByName(schema, rootName);
      ok = true;
      for (const f of fields) {
        const field = cur?.p?.[f];
        if (!field) {
          ok = false;
          break;
        }
        cur = resolve(schema, field);
      }
    }
  }
  cache.set(path, ok);
  return ok;
}

export function needsContext(
  schema: JtdMinRoot,
  user: CurrentUser | undefined,
): NeedsContext {
  return { schema, user, has: (path) => schemaHas(schema, path) };
}

/** Whether an extension's `needs` holds (none: yes; a throw: no). */
export function holds(needs: Needs | undefined, ctx: NeedsContext): boolean {
  if (!needs) return true;
  try {
    return needs(ctx) === true;
  } catch {
    return false;
  }
}
