import React from "react";
import {
  createBrowserRouter,
  createMemoryRouter,
  RouterProvider,
} from "react-router";
import PartonRoutes from "./routes";
import PartonUIConfigManager, { type PartonUIConfigInput } from "./config";
import { AuthManager } from "./auth";
import PartonProviders from "../controls/providers";

export interface BaseManagerProps {
  config?: PartonUIConfigInput;
  /** wrap the pages in an AuthManager (`true`, or its `to`) */
  auth?: boolean | { to?: string };
  /** child levels each page loads (default 1) */
  levels?: number;
  /** the router's basename (the app served below `/`) */
  basename?: string;
  /** render inside a router of your own instead of a browser data router */
  router?: false;
  children?: React.ReactNode;
}

const Body = React.createContext<React.ReactNode>(null);

/** The one route's element: whatever the manager renders now. */
function CurrentBody() {
  return <>{React.useContext(Body)}</>;
}

export interface PartonRouterProps {
  basename?: string;
  /** a memory router starting here (tests, no browser history) instead of the browser's */
  initialPath?: string;
  children?: React.ReactNode;
}

/**
 * A data router (so `useBlocker` and the other data APIs work) whose one
 * splat route renders `children`. The router is made once per `basename`
 * (and `initialPath`); `children` reach it through context, so a new render
 * does not remake it.
 */
export function PartonRouter(props: PartonRouterProps) {
  const { basename, initialPath } = props;
  const router = React.useMemo(() => {
    const routes = [{ path: "*", element: <CurrentBody /> }];
    return initialPath === undefined
      ? createBrowserRouter(routes, { basename })
      : createMemoryRouter(routes, {
          basename,
          initialEntries: [initialPath],
        });
  }, [basename, initialPath]);
  React.useEffect(() => () => router.dispose(), [router]);
  return (
    <Body.Provider value={props.children}>
      <RouterProvider router={router} />
    </Body.Provider>
  );
}

/**
 * A whole app: config (and the role's schema), a browser data router,
 * optionally the auth manager, the plugins' providers, and `PartonRoutes`: the plugins' routes, else
 * the page at the current location. `children` render before them (inside
 * the router), e.g. global chrome.
 */
export default function BaseManager(props: BaseManagerProps) {
  const page = (
    <PartonProviders>
      {props.children}
      <PartonRoutes levels={props.levels} />
    </PartonProviders>
  );
  const auth = props.auth;
  const body = auth ? (
    <AuthManager to={typeof auth === "object" ? auth.to : undefined}>
      {page}
    </AuthManager>
  ) : (
    page
  );
  return (
    <PartonUIConfigManager config={props.config}>
      {props.router === false ? (
        body
      ) : (
        <PartonRouter basename={props.basename}>{body}</PartonRouter>
      )}
    </PartonUIConfigManager>
  );
}
