import { gql } from "../gql";

/**
 * `getPage(uri, levels)`: the item at `uri` (a path on the request's site)
 * and its children to `levels`.
 *
 * parton-rs answers it as JSON (`GQLTJson`): the cleaner drops the selection
 * set below, since a scalar has none, and the whole page comes back. The
 * selection is what the TS parton's `Page` type had, so the same document
 * still works against it.
 */
export const getPageQuery = gql`
  query getPage($uri: String!, $levels: Int) {
    getPage(uri: $uri, levels: $levels) {
      id
      name
      displayName
      webPath
      values
      props
      layout {
        id
        path
        props
      }
      sublayouts {
        id
        placeholder
        index
        path
        props
      }
    }
  }
`;

export interface PageLayout {
  id?: string | number;
  path: string;
  props: Record<string, unknown>;
}

export interface PageSublayout {
  id?: string | number;
  path: string;
  placeholder: string;
  index: number;
  props: Record<string, unknown>;
}

/** A page as the managers and controls see it. */
export interface Page {
  id: string | number;
  name: string;
  displayName: string;
  /** the path the page answers (for a dynamic item: the requested path) */
  webPath: string;
  /** the item's own path on the site */
  path?: string;
  /** the item's type */
  type?: string;
  /** a dynamic item: the part of the path below the item */
  rest?: string;
  values: Record<string, unknown>;
  props: Record<string, unknown>;
  layout: PageLayout | undefined;
  sublayouts: PageSublayout[];
  children: Page[];
}

type Json = Record<string, unknown>;

const isObject = (v: unknown): v is Json =>
  !!v && typeof v === "object" && !Array.isArray(v);

function layoutOf(v: unknown): PageLayout | undefined {
  if (typeof v === "string" && v) return { path: v, props: {} };
  if (isObject(v) && typeof v.path === "string") {
    return {
      ...(v.id !== undefined ? { id: v.id as string | number } : {}),
      path: v.path,
      props: isObject(v.props) ? v.props : {},
    };
  }
  return undefined;
}

function sublayoutsOf(v: unknown): PageSublayout[] {
  if (!Array.isArray(v)) return [];
  return v
    .filter(
      (s): s is Json =>
        isObject(s) &&
        typeof s.path === "string" &&
        typeof s.placeholder === "string",
    )
    .map((s, i) => ({
      ...(s.id !== undefined ? { id: s.id as string | number } : {}),
      path: s.path as string,
      placeholder: s.placeholder as string,
      index: typeof s.index === "number" ? s.index : i,
      props: isObject(s.props) ? s.props : {},
    }))
    .sort((a, b) => a.index - b.index);
}

/**
 * A page from either server, in one shape.
 *
 * - parton-rs (`parton-items`): `{id, path, name, type, values, children,
 *   rest?}`; the layout, sublayouts, display name and props are the item's
 *   values (`values.layout` as a path or `{path, props}`,
 *   `values.sublayouts` as `[{path, placeholder, props, index?}]`,
 *   `values.displayName`, `values.props`).
 * - TS parton: `layout`, `sublayouts`, `displayName`, `webPath`, `props` at
 *   the top (resolved by the server); those win when present.
 */
export function normalizePage(
  raw: unknown,
  webPath?: string,
): Page | undefined {
  if (!isObject(raw) || raw.id === undefined || raw.id === null)
    return undefined;
  const values = isObject(raw.values) ? raw.values : {};
  const path = typeof raw.path === "string" ? raw.path : undefined;
  const name = typeof raw.name === "string" ? raw.name : "";
  const ownPath =
    typeof raw.webPath === "string" ? raw.webPath : (webPath ?? path ?? "/");
  const children = Array.isArray(raw.children)
    ? raw.children
        .map((c) => normalizePage(c))
        .filter((c): c is Page => c !== undefined)
    : [];
  const displayName =
    typeof raw.displayName === "string"
      ? raw.displayName
      : typeof values.displayName === "string"
        ? values.displayName
        : name;
  return {
    id: raw.id as string | number,
    name,
    displayName,
    webPath: ownPath,
    ...(path !== undefined ? { path } : {}),
    ...(typeof raw.type === "string" ? { type: raw.type } : {}),
    ...(typeof raw.rest === "string" ? { rest: raw.rest } : {}),
    values,
    props: isObject(raw.props)
      ? raw.props
      : isObject(values.props)
        ? values.props
        : {},
    layout: layoutOf(raw.layout) ?? layoutOf(values.layout),
    sublayouts:
      raw.sublayouts !== undefined && raw.sublayouts !== null
        ? sublayoutsOf(raw.sublayouts)
        : sublayoutsOf(values.sublayouts),
    children,
  };
}

/** The page in a `getPage` answer (`{getPage: ...}`). */
export function getPageQueryResult(
  result: { data?: unknown } | undefined,
  webPath?: string,
): Page | undefined {
  const data = result?.data;
  if (!isObject(data)) return undefined;
  return normalizePage(data.getPage, webPath);
}
