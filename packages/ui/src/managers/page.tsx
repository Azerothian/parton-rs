import React, { useContext, useEffect, useMemo } from "react";
import { useLocation } from "react-router";
import { DefaultError, PartonUIConfigContext } from "./config";
import { RenderExtension, useGate } from "../plugins/hooks";
import type { Entry, LayoutExtension, Registry } from "../plugins/types";
import { useQuery } from "../data";
import { getPageQuery, getPageQueryResult, type Page } from "../logic/page";

export type { Page };

export const PageContext = React.createContext<{
  page: Page | undefined;
}>({
  page: undefined,
});
export const PageProvider = PageContext.Provider;
export const PageConsumer = PageContext.Consumer;

export interface PageManagerProps {
  /** child levels to load with the page (default 1) */
  levels?: number;
  /** sets `document.title` from the page (default true) */
  setTitle?: boolean;
}

/**
 * The page at the router's location: `getPage(uri: <path>)` (parton-rs
 * looks the item up by its path on the request's site, which the server
 * takes from the request's host), rendered with the layout registered for
 * `page.layout.path`, else for the page's item `type`, in its own error
 * boundary. No page, or no layout for it (or one whose `needs` do not
 * hold), renders `controls.F404`; a failed query renders `controls.Error`.
 */
const EMPTY_PROPS: Record<string, unknown> = {};

export default function Page(props: PageManagerProps) {
  const { levels = 1, setTitle = true } = props;
  const location = useLocation();
  const variables = useMemo(
    () => ({ uri: location.pathname, levels }),
    [location.pathname, levels],
  );
  const result = useQuery(getPageQuery, variables);
  const { isLoading, error, data } = result;
  const page = useMemo(
    () => getPageQueryResult({ data }, location.pathname),
    [data, location.pathname],
  );
  const pageContextValue = useMemo(() => ({ page }), [page]);

  useEffect(() => {
    if (setTitle && page) {
      document.title = page.displayName;
    }
  }, [page, setTitle]);

  const config = useContext(PartonUIConfigContext);
  const gate = useGate();
  const { registry } = config;
  const { Loader, F404, Error: ErrorControl = DefaultError } = config.controls;

  if (error) {
    return <ErrorControl error={error} />;
  }
  if (!page) {
    return isLoading ? <Loader /> : <F404 />;
  }
  const entry = layoutFor(registry, page, gate);
  if (!entry) {
    return <F404 />;
  }
  return (
    <PageProvider value={pageContextValue}>
      <RenderExtension
        entry={entry}
        resetKey={page.webPath}
        props={page.layout?.props ?? EMPTY_PROPS}
      />
    </PageProvider>
  );
}

/** The layout a page renders with: by its `layout.path`, else by its item `type`. */
export function layoutFor(
  registry: Registry,
  page: Page,
  gate: (e: LayoutExtension) => boolean = () => true,
): Entry<LayoutExtension> | undefined {
  const byPath = page.layout
    ? registry.layouts.get(page.layout.path)
    : undefined;
  if (byPath && gate(byPath)) return byPath;
  const byType = page.type ? registry.layoutsByType.get(page.type) : undefined;
  if (byType && gate(byType)) return byType;
  return undefined;
}

export function usePage() {
  return useContext(PageContext);
}
