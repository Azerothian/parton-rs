import React from "react";
import { usePartonUIConfig } from "../managers/config";
import { ExtensionBoundary } from "./boundary";

/**
 * `children` inside every registered provider (`kind: "provider"`), the
 * lowest `order` outermost. A provider that throws is left out (its
 * children render without it) and reported to `onError`.
 * `BaseManager` and `WithParton` render this inside the router.
 */
export default function PartonProviders(props: { children?: React.ReactNode }) {
  const { registry, onError } = usePartonUIConfig();
  return registry.providers.reduceRight<React.ReactNode>(
    (inner, entry) => {
      const Provider = entry.component;
      return (
        <ExtensionBoundary
          key={entry.extensionId}
          info={{ plugin: entry.plugin, extension: entry.extensionId }}
          onError={onError}
          fallback={() => inner}
        >
          <Provider>{inner}</Provider>
        </ExtensionBoundary>
      );
    },
    <>{props.children}</>,
  );
}
