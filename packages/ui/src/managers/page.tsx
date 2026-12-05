import React, { Suspense, useContext, useEffect } from "react";
import { useLocation } from "react-router-dom";
import { PartonUIConfigContext } from "./config";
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
 * takes from the request's host), rendered with `layouts[page.layout.path]`.
 * No page (or no layout for it) renders `controls.F404`.
 */
export default function Page(props: PageManagerProps) {
  const { levels = 1, setTitle = true } = props;
  const location = useLocation();
  const result = useQuery(getPageQuery, {
    uri: location.pathname,
    levels,
  });
  const { isLoading, error } = result;
  const page = getPageQueryResult(result, location.pathname);

  useEffect(() => {
    if (setTitle && page) {
      document.title = page.displayName;
    }
  }, [page, setTitle]);

  const config = useContext(PartonUIConfigContext);
  const { layouts } = config;
  const { Loader, F404 } = config.controls;

  if (error) {
    return <>{`Error! ${error.message}`}</>;
  }
  if (!page) {
    return isLoading ? <Loader /> : <F404 />;
  }
  const Layout = page.layout ? layouts[page.layout.path] : undefined;
  if (!Layout) {
    return <F404 />;
  }
  return (
    <PageProvider value={{ page }}>
      <Suspense fallback={<Loader />}>
        <Layout {...(page.layout?.props ?? {})} />
      </Suspense>
    </PageProvider>
  );
}

export function usePage() {
  return useContext(PageContext);
}
