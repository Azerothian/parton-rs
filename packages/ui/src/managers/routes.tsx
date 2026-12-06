import React from "react";
import { Route, Routes, useLocation } from "react-router-dom";
import { usePartonUIConfig } from "./config";
import Page from "./page";
import { RenderExtension, useGate } from "../plugins/hooks";

export interface PartonRoutesProps {
  /** child levels each CMS page loads (default 1) */
  levels?: number;
  /** what renders a path no route matches (default: `Page`, the CMS page) */
  fallback?: React.ReactNode;
}

/**
 * The plugins' `route` extensions whose `needs` hold (react-router ranks
 * them), and the CMS page (`Page`) for every other path. A route whose
 * `needs` do not hold is not registered: its path falls through to the
 * page, which the server answers (a 404 for the role).
 */
export default function PartonRoutes(props: PartonRoutesProps) {
  const { registry } = usePartonUIConfig();
  const gate = useGate();
  const location = useLocation();
  return (
    <Routes>
      {registry.routes.filter(gate).map((r) => (
        <Route
          key={r.extensionId}
          path={r.path}
          element={<RenderExtension entry={r} resetKey={location.pathname} />}
        />
      ))}
      <Route
        path="*"
        element={props.fallback ?? <Page levels={props.levels} />}
      />
    </Routes>
  );
}
