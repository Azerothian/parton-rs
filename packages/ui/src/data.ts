import {
  useMutation as useTSMutation,
  useQuery as useTSQuery,
  type UseMutationOptions,
  type UseQueryOptions,
} from "@tanstack/react-query";
import type { DocumentNode } from "graphql";
import { print } from "graphql";
import { usePartonUIConfig } from "./managers/config";
import type { UploadFile } from "./client";

type Variables = Record<string, unknown>;

/** The key a query is cached under: the role's schema, the document, the variables. */
export function queryKey(
  schemaVersion: number,
  doc: DocumentNode,
  variables?: Variables,
) {
  return ["parton", schemaVersion, print(doc), variables ?? {}] as const;
}

function useSchema() {
  const ui = usePartonUIConfig();
  const { jtdSchema } = ui.graphql;
  if (!jtdSchema) {
    throw new Error("JTD schema not loaded: use inside PartonUIConfigManager");
  }
  return { ui, schema: jtdSchema };
}

/**
 * A GraphQL query, fitted to the caller's role (see `cleanDocument`) and
 * cached per role, document and variables. `data` is the GraphQL `data`.
 */
export function useQuery<TData = unknown>(
  query: DocumentNode,
  variables?: Variables,
  options?: Omit<
    UseQueryOptions<TData, Error, TData, readonly unknown[]>,
    "queryKey" | "queryFn"
  >,
) {
  const { ui, schema } = useSchema();
  return useTSQuery({
    queryKey: queryKey(ui.schemaVersion, query, variables),
    queryFn: () => ui.client.request<TData>(query, schema, variables),
    ...options,
  });
}

/** A GraphQL mutation, fitted to the caller's role. */
export function useMutation<TData = unknown, TVariables = Variables>(
  mutation: DocumentNode,
  options?: Omit<UseMutationOptions<TData, Error, TVariables>, "mutationFn">,
) {
  const { ui, schema } = useSchema();
  return useTSMutation<TData, Error, TVariables>({
    mutationFn: (variables: TVariables) =>
      ui.client.request<TData>(
        mutation,
        schema,
        (variables ?? undefined) as Variables | undefined,
      ),
    ...options,
  });
}

/** A GraphQL mutation with files (multipart, with parton's preflight header). */
export function useUpload<TData = unknown>(
  mutation: DocumentNode,
  options?: Omit<
    UseMutationOptions<
      TData,
      Error,
      { variables?: Variables; files: UploadFile[] }
    >,
    "mutationFn"
  >,
) {
  const { ui, schema } = useSchema();
  return useTSMutation<
    TData,
    Error,
    { variables?: Variables; files: UploadFile[] }
  >({
    mutationFn: ({ variables, files }) =>
      ui.client.upload<TData>(mutation, schema, variables ?? {}, files),
    ...options,
  });
}
