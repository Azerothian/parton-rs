import React, { useEffect } from "react";
import { usePartonUIConfig } from "../managers/config";
import { usePage } from "../managers/page";
import { RenderExtension, useGate } from "../plugins/hooks";

export interface PlaceholderProps {
  /** the placeholder name the page's sublayouts point at */
  name: string;
  /** extra props for every sublayout rendered here */
  props?: Record<string, unknown>;
  [key: string]: unknown;
}

/** Tells `onProblems` once that a sublayout path has no component, renders nothing. */
function Missing({ path }: { path: string }) {
  const { onProblems } = usePartonUIConfig();
  useEffect(() => {
    onProblems([
      { plugin: "app", message: `no sublayout component for ${path}; skipped` },
    ]);
  }, [onProblems, path]);
  return null;
}

/**
 * Renders the page's sublayouts for placeholder `name`, in `index` order,
 * each with the sublayout registered for its path (each in its own error
 * boundary). Each gets the sublayout's props, the page's values, this
 * placeholder's `props`, the other props given here, and `page`. A
 * sublayout path with no component is skipped (and reported to
 * `onProblems`); one whose `needs` do not hold is skipped.
 */
export default function Placeholder(props: PlaceholderProps) {
  const { name, props: placeholderProps, ...rest } = props;
  const { registry } = usePartonUIConfig();
  const gate = useGate();
  const { page } = usePage();
  if (!page) {
    return <React.Fragment />;
  }
  return (
    <>
      {page.sublayouts
        .filter((sl) => sl.placeholder === name)
        .map((sl) => {
          const key = `${sl.id ?? sl.path}#${sl.index}`;
          const entry = registry.sublayouts.get(sl.path);
          if (!entry) return <Missing key={key} path={sl.path} />;
          if (!gate(entry)) return null;
          const merged = Object.assign(
            {},
            sl.props,
            page.values,
            placeholderProps,
            rest,
            { page },
          );
          return (
            <RenderExtension
              key={key}
              entry={entry}
              resetKey={page.webPath}
              props={merged}
            />
          );
        })}
    </>
  );
}
