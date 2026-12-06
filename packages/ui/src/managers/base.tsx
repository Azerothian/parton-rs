import React from "react";
import { BrowserRouter } from "react-router-dom";
import PartonRoutes from "./routes";
import PartonUIConfigManager, { type PartonUIConfigInput } from "./config";
import { AuthManager } from "./auth";

export interface BaseManagerProps {
  config?: PartonUIConfigInput;
  /** wrap the pages in an AuthManager (`true`, or its `to`) */
  auth?: boolean | { to?: string };
  /** child levels each page loads (default 1) */
  levels?: number;
  /** the `BrowserRouter`'s basename (the app served below `/`) */
  basename?: string;
  /** render inside a router of your own instead of a `BrowserRouter` */
  router?: false;
  children?: React.ReactNode;
}

/**
 * A whole app: config (and the role's schema), a browser router, optionally
 * the auth manager, and `PartonRoutes`: the plugins' routes, else the page
 * at the current location. `children` render before them (inside the
 * router), e.g. global chrome.
 */
export default function BaseManager(props: BaseManagerProps) {
  const page = (
    <>
      {props.children}
      <PartonRoutes levels={props.levels} />
    </>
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
        <BrowserRouter basename={props.basename}>{body}</BrowserRouter>
      )}
    </PartonUIConfigManager>
  );
}
