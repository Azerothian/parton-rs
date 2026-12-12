/**
 * The role's schema as minified JSON Type Definition (graphql-jtd 4.0, what
 * parton-gqljdt serves at `/gqljdt.api/<roleHex>`), and the cleaner that
 * fits a GraphQL document and its variables to it.
 *
 * Each role gets its own GraphQL schema, so one document written against the
 * full schema is cut down to what the caller's role can see before it is
 * sent: fields, arguments and input fields the role does not have are
 * dropped, then selections left empty, then variables nothing uses. An
 * operation left with nothing to ask is not sent at all (its data is `{}`).
 */
import {
  Kind,
  type ArgumentNode,
  type DirectiveNode,
  type DocumentNode,
  type FragmentDefinitionNode,
  type OperationDefinitionNode,
  type SelectionNode,
  type SelectionSetNode,
  type TypeNode,
  type ValueNode,
} from "graphql";

/** Minified type keywords (`t`). */
export const JtdMinType = {
  BOOLEAN: "b",
  STRING: "st",
  TIMESTAMP: "tz",
  FLOAT32: "f32",
  FLOAT64: "f64",
  INT8: "i8",
  UINT8: "ui8",
  INT16: "i16",
  UINT16: "ui16",
  INT32: "i32",
  UINT32: "ui32",
  UNKNOWN: "u",
} as const;

/** Minified metadata (graphql-jtd 4.0). */
export interface JtdMinMetadata {
  /** the GraphQL type name */
  n?: string;
  /** a root operation type */
  re?: boolean;
  /** an `ID` scalar */
  id?: boolean;
  /** an interface definition */
  if?: boolean;
  /** a union definition */
  un?: boolean;
  /** an interface's implementations */
  im?: string[];
  [key: string]: unknown;
}

/** One minified definition (graphql-jtd 4.0). */
export interface JtdMin {
  md?: JtdMinMetadata;
  /** non-null at this level */
  rq?: boolean;
  /** a named object, input, interface, union or enum (in `def`) */
  ref?: string;
  /** a scalar */
  t?: string;
  /** enum values */
  em?: string[];
  /** list elements (one `el` per list level) */
  el?: JtdMin;
  v?: JtdMin;
  /** fields of an object, interface or input object */
  p?: Record<string, JtdMin>;
  /** union discriminator (`__typename`) */
  d?: string;
  /** union members, by name */
  mp?: Record<string, JtdMin>;
  /** a field's arguments */
  args?: Record<string, JtdMin>;
}

/** The minified document parton-gqljdt serves (graphql-jtd 4.0). */
export interface JtdMinRoot {
  /** the root operation type names */
  md: { query?: string; mutation?: string; subscription?: string };
  /** every non-root type, by name */
  def: Record<string, JtdMin>;
  /** the root operation types, by name */
  p: Record<string, JtdMin>;
}

/** Whether `doc` looks like a graphql-jtd 4.0 minified root. */
export function isJtdMinRoot(doc: unknown): doc is JtdMinRoot {
  if (!doc || typeof doc !== "object") return false;
  const d = doc as Record<string, unknown>;
  return (
    !!d.md &&
    typeof d.md === "object" &&
    !!d.p &&
    typeof d.p === "object" &&
    (d.def === undefined || typeof d.def === "object")
  );
}

/** The named type under every list level. */
export function named(t: JtdMin): JtdMin {
  let cur = t;
  while (cur.el) cur = cur.el;
  return cur;
}

/** A type by name: a definition or a root type. */
export function typeByName(
  schema: JtdMinRoot,
  name: string,
): JtdMin | undefined {
  return schema.def?.[name] ?? schema.p?.[name];
}

/** The definition behind a field or argument type (its named type resolved). */
export function resolve(
  schema: JtdMinRoot,
  t: JtdMin | undefined,
): JtdMin | undefined {
  if (!t) return undefined;
  const n = named(t);
  if (n.ref !== undefined) return typeByName(schema, n.ref);
  return n;
}

/** A scalar or enum: no selection set. */
export function isLeaf(t: JtdMin): boolean {
  return t.t !== undefined || t.em !== undefined;
}

const BUILTIN_SCALARS: Record<string, JtdMin> = {
  Int: { t: JtdMinType.INT32 },
  Float: { t: JtdMinType.FLOAT32 },
  String: { t: JtdMinType.STRING },
  ID: { t: JtdMinType.STRING, md: { id: true } },
  Boolean: { t: JtdMinType.BOOLEAN },
};

/** A variable's declared type as a JTD definition. */
export function typeFromNode(node: TypeNode): JtdMin {
  switch (node.kind) {
    case Kind.NON_NULL_TYPE:
      return { ...typeFromNode(node.type), rq: true };
    case Kind.LIST_TYPE:
      return { el: typeFromNode(node.type) };
    default: {
      const name = node.name.value;
      return BUILTIN_SCALARS[name]
        ? { ...BUILTIN_SCALARS[name] }
        : { ref: name };
    }
  }
}

/** What was left of one operation. */
export interface CleanedOperation {
  name?: string;
  operation: "query" | "mutation" | "subscription";
  /** nothing in it is in this role's schema: do not send it */
  empty: boolean;
  /** the kept variables' declared types */
  variableTypes: Record<string, JtdMin>;
}

export interface CleanedDocument {
  doc: DocumentNode;
  operations: CleanedOperation[];
}

/** Fits `doc` to the role's schema. */
export function cleanDocument(
  doc: DocumentNode,
  schema: JtdMinRoot,
): CleanedDocument {
  const fragments = new Map<string, FragmentDefinitionNode>();
  for (const d of doc.definitions) {
    if (d.kind === Kind.FRAGMENT_DEFINITION) fragments.set(d.name.value, d);
  }
  // fragments are cleaned on first use (they may spread each other)
  const cleanedFragments = new Map<string, FragmentDefinitionNode | null>();
  const fragmentVars = new Map<string, Set<string>>();
  const inProgress = new Set<string>();

  function cleanFragment(name: string): FragmentDefinitionNode | null {
    if (cleanedFragments.has(name)) return cleanedFragments.get(name) ?? null;
    const f = fragments.get(name);
    if (!f || inProgress.has(name)) return null;
    inProgress.add(name);
    const used = new Set<string>();
    const on = typeByName(schema, f.typeCondition.name.value);
    let result: FragmentDefinitionNode | null = null;
    if (on) {
      const selectionSet = cleanSelectionSet(f.selectionSet, on, used);
      if (selectionSet) {
        result = {
          ...f,
          directives: markDirectives(f.directives, used),
          selectionSet,
        };
      }
    }
    inProgress.delete(name);
    cleanedFragments.set(name, result);
    fragmentVars.set(name, used);
    return result;
  }

  function markDirectives(
    directives: readonly DirectiveNode[] | undefined,
    used: Set<string>,
  ) {
    for (const d of directives ?? []) {
      for (const a of d.arguments ?? []) collectVariables(a.value, used);
    }
    return directives;
  }

  function cleanSelectionSet(
    set: SelectionSetNode,
    parent: JtdMin,
    used: Set<string>,
  ): SelectionSetNode | null {
    const selections: SelectionNode[] = [];
    for (const s of set.selections) {
      const kept = cleanSelection(s, parent, used);
      if (kept) selections.push(kept);
    }
    // `__typename` alone says nothing the role asked for
    const meaningful = selections.some(
      (s) => s.kind !== Kind.FIELD || !s.name.value.startsWith("__"),
    );
    if (!meaningful) return null;
    return { ...set, selections };
  }

  function cleanSelection(
    s: SelectionNode,
    parent: JtdMin,
    used: Set<string>,
  ): SelectionNode | null {
    switch (s.kind) {
      case Kind.FIELD: {
        const name = s.name.value;
        if (name.startsWith("__")) {
          markDirectives(s.directives, used);
          return s;
        }
        const field = parent.p?.[name];
        if (!field) return null;
        const target = resolve(schema, field);
        let selectionSet: SelectionSetNode | undefined;
        let childUsed: Set<string> | undefined;
        if (s.selectionSet) {
          // a selection on a scalar (such as `getPage`'s JSON) asks for all of it
          if (target && !isLeaf(target)) {
            childUsed = new Set<string>();
            const cleaned = cleanSelectionSet(
              s.selectionSet,
              target,
              childUsed,
            );
            if (!cleaned) return null;
            selectionSet = cleaned;
          }
        }
        const args: ArgumentNode[] = [];
        for (const a of s.arguments ?? []) {
          const argType = field.args?.[a.name.value];
          if (!argType) continue;
          const value = cleanValueNode(a.value, argType, used);
          if (value) args.push({ ...a, value });
        }
        if (childUsed) {
          for (const v of childUsed) used.add(v);
        }
        markDirectives(s.directives, used);
        if (!s.selectionSet) {
          return { ...s, arguments: args };
        }
        return { ...s, arguments: args, selectionSet };
      }
      case Kind.INLINE_FRAGMENT: {
        const on = s.typeCondition
          ? typeByName(schema, s.typeCondition.name.value)
          : parent;
        if (!on) return null;
        const childUsed = new Set<string>();
        const selectionSet = cleanSelectionSet(s.selectionSet, on, childUsed);
        if (!selectionSet) return null;
        for (const v of childUsed) used.add(v);
        markDirectives(s.directives, used);
        return { ...s, selectionSet };
      }
      case Kind.FRAGMENT_SPREAD: {
        const f = cleanFragment(s.name.value);
        if (!f) return null;
        for (const v of fragmentVars.get(s.name.value) ?? []) used.add(v);
        markDirectives(s.directives, used);
        return s;
      }
    }
  }

  function cleanValueNode(
    value: ValueNode,
    type: JtdMin,
    used: Set<string>,
  ): ValueNode | null {
    switch (value.kind) {
      case Kind.VARIABLE:
        used.add(value.name.value);
        return value;
      case Kind.LIST: {
        const item = type.el ?? type;
        return {
          ...value,
          values: value.values
            .map((v) => cleanValueNode(v, item, used))
            .filter((v): v is ValueNode => v !== null),
        };
      }
      case Kind.OBJECT: {
        const input = resolve(schema, type);
        if (!input?.p) return value;
        const fields = [];
        for (const f of value.fields) {
          const ft = input.p[f.name.value];
          if (!ft) continue;
          const v = cleanValueNode(f.value, ft, used);
          if (v) fields.push({ ...f, value: v });
        }
        return { ...value, fields };
      }
      case Kind.ENUM: {
        const e = resolve(schema, type);
        if (e?.em && !e.em.includes(value.value)) return null;
        return value;
      }
      default:
        return value;
    }
  }

  const operations: CleanedOperation[] = [];
  const definitions = [];
  const keptFragments = new Set<string>();
  for (const d of doc.definitions) {
    if (d.kind !== Kind.OPERATION_DEFINITION) continue;
    const rootName = schema.md[d.operation];
    const root = rootName ? schema.p?.[rootName] : undefined;
    const used = new Set<string>();
    const selectionSet = root
      ? cleanSelectionSet(d.selectionSet, root, used)
      : null;
    markDirectives(d.directives, used);
    const variableDefinitions = (d.variableDefinitions ?? []).filter((v) =>
      used.has(v.variable.name.value),
    );
    operations.push({
      name: d.name?.value,
      operation: d.operation,
      empty: !selectionSet,
      variableTypes: Object.fromEntries(
        variableDefinitions.map((v) => [
          v.variable.name.value,
          typeFromNode(v.type),
        ]),
      ),
    });
    if (!selectionSet) continue;
    collectSpreads(selectionSet, keptFragments, cleanedFragments);
    const op: OperationDefinitionNode = {
      ...d,
      variableDefinitions,
      selectionSet,
    };
    definitions.push(op);
  }
  for (const name of keptFragments) {
    const f = cleanedFragments.get(name);
    if (f) definitions.push(f);
  }
  return { doc: { ...doc, definitions }, operations };
}

function collectSpreads(
  set: SelectionSetNode,
  out: Set<string>,
  fragments: Map<string, FragmentDefinitionNode | null>,
) {
  for (const s of set.selections) {
    if (s.kind === Kind.FRAGMENT_SPREAD) {
      if (out.has(s.name.value)) continue;
      out.add(s.name.value);
      const f = fragments.get(s.name.value);
      if (f) collectSpreads(f.selectionSet, out, fragments);
    } else if (s.selectionSet) {
      collectSpreads(s.selectionSet, out, fragments);
    }
  }
}

function collectVariables(value: ValueNode, used: Set<string>) {
  switch (value.kind) {
    case Kind.VARIABLE:
      used.add(value.name.value);
      break;
    case Kind.LIST:
      value.values.forEach((v) => collectVariables(v, used));
      break;
    case Kind.OBJECT:
      value.fields.forEach((f) => collectVariables(f.value, used));
      break;
    default:
      break;
  }
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return (
    !!v &&
    typeof v === "object" &&
    !Array.isArray(v) &&
    (Object.getPrototypeOf(v) === Object.prototype ||
      Object.getPrototypeOf(v) === null)
  );
}

const enumSets = new WeakMap<JtdMin, Set<string>>();
function enumSet(def: JtdMin): Set<string> {
  let set = enumSets.get(def);
  if (!set) {
    set = new Set(def.em);
    enumSets.set(def, set);
  }
  return set;
}

/** True when `type` is a non-list scalar that `cleanValue` never modifies or strips. */
function isPassThroughType(type: JtdMin, schema: JtdMinRoot): boolean {
  if (type.el) return false;
  const def = resolve(schema, type);
  return !def || (!def.el && !def.em && !def.p);
}

/** Fits one value to its type: unknown input fields and enum values go. */
export function cleanValue(
  value: unknown,
  type: JtdMin,
  schema: JtdMinRoot,
): unknown {
  if (value === null || value === undefined) return value;
  if (type.el) {
    if (Array.isArray(value)) {
      const elemType = type.el;
      if (isPassThroughType(elemType, schema)) {
        // Plain scalar list: only drop `undefined` entries if any exist.
        let hasUndef = false;
        for (let i = 0; i < value.length; i++) {
          if (value[i] === undefined) {
            hasUndef = true;
            break;
          }
        }
        return hasUndef ? value.filter((v) => v !== undefined) : value;
      }
      const out: unknown[] = [];
      for (let i = 0; i < value.length; i++) {
        const cleaned = cleanValue(value[i], elemType, schema);
        if (cleaned !== undefined) out.push(cleaned);
      }
      return out;
    }
    return cleanValue(value, type.el, schema);
  }
  const def = resolve(schema, type);
  if (!def) return value;
  if (def.em) {
    return typeof value === "string" && enumSet(def).has(value)
      ? value
      : undefined;
  }
  if (def.p && isPlainObject(value)) {
    const out: Record<string, unknown> = {};
    for (const k of Object.keys(value)) {
      const ft = def.p[k];
      if (!ft) continue;
      const cleaned = cleanValue(value[k], ft, schema);
      if (cleaned !== undefined) out[k] = cleaned;
    }
    return out;
  }
  return value;
}

/** The variables an operation still declares, fitted to their types. */
export function cleanVariables(
  operation: CleanedOperation,
  schema: JtdMinRoot,
  variables: Record<string, unknown> | undefined,
): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  if (!variables) return out;
  for (const [k, type] of Object.entries(operation.variableTypes)) {
    if (variables[k] === undefined) continue;
    const v = cleanValue(variables[k], type, schema);
    if (v !== undefined) out[k] = v;
  }
  return out;
}
