import { resolve, typeByName, type JtdMinRoot } from "../jtd";
import type { Needs, NeedsContext } from "./types";
import type { CurrentUser } from "../logic/user";

/**
 * Whether `schema` has `path`: `<operation>.<field>.<field>…`, following
 * each field's type (e.g. `"mutation.models.Item.create"`).
 */
export function schemaHas(schema: JtdMinRoot, path: string): boolean {
  const [op, ...fields] = path.split(".");
  if (op !== "query" && op !== "mutation" && op !== "subscription")
    return false;
  const rootName = schema.md?.[op];
  if (!rootName || fields.length === 0) return false;
  let cur = typeByName(schema, rootName);
  for (const f of fields) {
    const field = cur?.p?.[f];
    if (!field) return false;
    cur = resolve(schema, field);
  }
  return true;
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
