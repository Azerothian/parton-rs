import React from "react";
import { BrowserRouter } from "react-router-dom";
import Page from "./page";
import PartonUIConfigManager, { type PartonUIConfigInput } from "./config";
import { AuthManager } from "./auth";

export interface BaseManagerProps {
  config?: PartonUIConfigInput;
  /** wrap the pages in an AuthManager (`true`, or its `to`) */
  auth?: boolean | { to?: string };
  /** child levels each page loads (default 1) */
  levels?: number;
  children?: React.ReactNode;
}

/**
 * A whole app: config (and the role's schema), a browser router, optionally
 * the auth manager, and the page at the current location. `children` render
 * before the page (inside the router), e.g. global chrome.
 */
export default function BaseManager(props: BaseManagerProps) {
  const page = (
    <>
      {props.children}
      <Page levels={props.levels} />
    </>
  );
  const auth = props.auth;
  return (
    <PartonUIConfigManager config={props.config}>
      <BrowserRouter>
        {auth ? (
          <AuthManager to={typeof auth === "object" ? auth.to : undefined}>
            {page}
          </AuthManager>
        ) : (
          page
        )}
      </BrowserRouter>
    </PartonUIConfigManager>
  );
}
