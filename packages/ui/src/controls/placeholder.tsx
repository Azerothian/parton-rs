import React, { Suspense } from "react";
import Loader from "./loader";
import { usePartonUIConfig } from "../managers/config";
import { usePage } from "../managers/page";

export interface PlaceholderProps {
  /** the placeholder name the page's sublayouts point at */
  name: string;
  /** extra props for every sublayout rendered here */
  props?: Record<string, unknown>;
  [key: string]: unknown;
}

/**
 * Renders the page's sublayouts for placeholder `name`, in `index` order,
 * each with `sublayouts[path]`. Each gets the sublayout's props, the page's
 * values, this placeholder's `props`, the other props given here, and
 * `page`. A sublayout without a component throws (a config error).
 */
export default function Placeholder(props: PlaceholderProps) {
  const { name, props: placeholderProps, ...rest } = props;
  const { sublayouts: components } = usePartonUIConfig();
  const { page } = usePage();
  if (!page) {
    return <React.Fragment />;
  }
  return (
    <>
      {page.sublayouts
        .filter((sl) => sl.placeholder === name)
        .map((sl, i) => {
          const Component = components[sl.path];
          if (!Component) {
            throw new Error(`No sublayout component for ${sl.path}`);
          }
          const merged = Object.assign(
            {},
            sl.props,
            page.values,
            placeholderProps,
            rest,
          );
          return (
            <Suspense key={`sl-${name}-${i}`} fallback={<Loader />}>
              <Component {...merged} page={page} />
            </Suspense>
          );
        })}
    </>
  );
}
