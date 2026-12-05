export {
  getRolesQuery,
  getRolesResult,
  getCurrentUserQuery,
  getCurrentUserResult,
  setPasswordMutation,
  type CurrentUser,
  type RoleSummary,
} from "./logic/user";

export {
  getPageQuery,
  getPageQueryResult,
  normalizePage,
  type Page as PageData,
  type PageLayout,
  type PageSublayout,
} from "./logic/page";

export { default as FileNotFound, Default404 } from "./controls/f404";
export {
  default as Placeholder,
  type PlaceholderProps,
} from "./controls/placeholder";
export { default as Loader, DefaultLoader } from "./controls/loader";

export {
  default as PartonUIConfigManager,
  PartonUIConfigContext,
  usePartonUIConfig,
  configDefaults,
  resolveConfig,
  type PartonUIConfig,
  type PartonUIConfigInput,
  type PartonUIContextValue,
  type LayoutCollection,
} from "./managers/config";

export {
  AuthManager,
  useAuth,
  type AuthContextValue,
  type AuthManagerProps,
} from "./managers/auth";

export { default as BaseManager, type BaseManagerProps } from "./managers/base";

export {
  default as Page,
  usePage,
  PageContext,
  type PageManagerProps,
} from "./managers/page";

export { useQuery, useMutation, useUpload, queryKey } from "./data";

export {
  createPartonClient,
  decodeJtd,
  endpointDefaults,
  PartonLoginError,
  PartonRequestError,
  type LoginUser,
  type PartonClient,
  type PartonEndpoint,
  type UploadFile,
} from "./client";

export {
  cleanDocument,
  cleanVariables,
  cleanValue,
  isJtdMinRoot,
  JtdMinType,
  type CleanedDocument,
  type CleanedOperation,
  type JtdMin,
  type JtdMinMetadata,
  type JtdMinRoot,
} from "./jtd";

export { gql } from "./gql";
