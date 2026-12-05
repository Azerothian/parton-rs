import React, { useCallback, useEffect, useMemo, useState } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { Default404 } from "../controls/f404";
import { DefaultLoader } from "../controls/loader";
import {
  createPartonClient,
  endpointDefaults,
  type PartonClient,
  type PartonEndpoint,
} from "../client";
import type { JtdMinRoot } from "../jtd";

export type LayoutCollection = Record<
  string,
  React.ComponentType<any> | React.LazyExoticComponent<React.ComponentType<any>>
>;

export interface PartonUIConfigGraphQL {
  /** a schema to start with (skips the first fetch), e.g. from SSR */
  jtdSchema: JtdMinRoot | undefined;
}

export interface PartonUIConfig {
  endpoint: PartonEndpoint;
  controls: {
    F404: React.ComponentType<any>;
    Loader: React.ComponentType<any>;
    /** shown when the schema cannot be loaded (default: the message) */
    Error?: React.ComponentType<{ error: Error }>;
  };
  /** item `values.sublayouts[].path` → component */
  sublayouts: LayoutCollection;
  /** item `values.layout` (path) → component */
  layouts: LayoutCollection;
  graphql: PartonUIConfigGraphQL;
}

/** What the managers, hooks and controls read. */
export interface PartonUIContextValue extends PartonUIConfig {
  client: PartonClient;
  /** bumps each time the schema is reloaded (part of every query key) */
  schemaVersion: number;
  /** reload the caller's schema (the role may have changed) and drop cached data */
  reloadSchema: () => Promise<void>;
}

export interface PartonUIConfigInput {
  endpoint?: Partial<PartonEndpoint>;
  controls?: Partial<PartonUIConfig["controls"]>;
  sublayouts?: LayoutCollection;
  layouts?: LayoutCollection;
  graphql?: Partial<PartonUIConfigGraphQL>;
}

export const configDefaults: PartonUIConfig = {
  endpoint: endpointDefaults,
  sublayouts: {},
  layouts: {},
  controls: {
    F404: Default404,
    Loader: DefaultLoader,
  },
  graphql: {
    jtdSchema: undefined,
  },
};

/** The defaults with `input` on top (nested objects merged). */
export function resolveConfig(input: PartonUIConfigInput = {}): PartonUIConfig {
  return {
    endpoint: { ...configDefaults.endpoint, ...input.endpoint },
    controls: { ...configDefaults.controls, ...input.controls },
    sublayouts: { ...configDefaults.sublayouts, ...input.sublayouts },
    layouts: { ...configDefaults.layouts, ...input.layouts },
    graphql: { ...configDefaults.graphql, ...input.graphql },
  };
}

const defaultContext: PartonUIContextValue = {
  ...configDefaults,
  client: createPartonClient(configDefaults.endpoint),
  schemaVersion: 0,
  reloadSchema: async () => {},
};

export const PartonUIConfigContext =
  React.createContext<PartonUIContextValue>(defaultContext);
export const PartonUIProvider = PartonUIConfigContext.Provider;
export const PartonUIConsumer = PartonUIConfigContext.Consumer;

export interface PartonUIConfigManagerProps {
  config?: PartonUIConfigInput;
  /** a QueryClient of your own (default: one per manager) */
  queryClient?: QueryClient;
  /** a fetch of your own (tests, SSR) */
  fetch?: typeof fetch;
  children?: React.ReactNode;
}

function DefaultError({ error }: { error: Error }) {
  return <>{`Error! ${error.message}`}</>;
}

/**
 * Loads the caller's schema (`/gqljdt.api`), then renders its children with
 * the config, the client and a QueryClient. Shows `controls.Loader` until
 * the schema is in.
 */
export default function PartonUIConfigManager(
  props: PartonUIConfigManagerProps,
) {
  const { config: input, fetch: fetchImpl } = props;
  const endpointKey = JSON.stringify(input?.endpoint ?? {});
  const config = useMemo(
    () => resolveConfig(input),
    // the endpoint decides the client; the rest is read as given
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [input],
  );
  const client = useMemo(
    () => createPartonClient(config.endpoint, fetchImpl),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [endpointKey, fetchImpl],
  );
  const [queryClient] = useState(() => props.queryClient ?? new QueryClient());
  const [schema, setSchema] = useState<JtdMinRoot | undefined>(
    input?.graphql?.jtdSchema,
  );
  const [schemaVersion, setSchemaVersion] = useState(0);
  const [error, setError] = useState<Error | undefined>();

  const reloadSchema = useCallback(async () => {
    try {
      const next = await client.fetchSchema();
      setError(undefined);
      setSchema(next);
      setSchemaVersion((v) => v + 1);
      queryClient.removeQueries({ queryKey: ["parton"] });
    } catch (e) {
      setError(e instanceof Error ? e : new Error(String(e)));
    }
  }, [client, queryClient]);

  useEffect(() => {
    if (input?.graphql?.jtdSchema) return;
    let live = true;
    client
      .fetchSchema()
      .then((s) => {
        if (live) {
          setError(undefined);
          setSchema(s);
        }
      })
      .catch((e: unknown) => {
        if (live) setError(e instanceof Error ? e : new Error(String(e)));
      });
    return () => {
      live = false;
    };
  }, [client, input?.graphql?.jtdSchema]);

  const value = useMemo<PartonUIContextValue>(
    () => ({
      ...config,
      graphql: { ...config.graphql, jtdSchema: schema },
      client,
      schemaVersion,
      reloadSchema,
    }),
    [config, schema, client, schemaVersion, reloadSchema],
  );

  const { Loader, Error: ErrorControl = DefaultError } = config.controls;
  if (!schema) {
    return error ? <ErrorControl error={error} /> : <Loader />;
  }
  return (
    <QueryClientProvider client={queryClient}>
      <PartonUIProvider value={value}>{props.children}</PartonUIProvider>
    </QueryClientProvider>
  );
}

export function usePartonUIConfig() {
  return React.useContext(PartonUIConfigContext);
}
