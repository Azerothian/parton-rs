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
export { default as Empty, DefaultEmpty } from "./controls/empty";
export {
  default as ErrorControl,
  type ErrorControlProps,
} from "./controls/error";
export { default as PartonProviders } from "./controls/providers";
export {
  default as Slot,
  type SlotProps as SlotComponentProps,
} from "./controls/slot";
export {
  ExtensionBoundary,
  type ExtensionBoundaryProps,
  type ExtensionErrorInfo,
} from "./controls/boundary";

export {
  default as PartonUIConfigManager,
  PartonUIConfigContext,
  PartonUIProvider,
  usePartonUIConfig,
  configDefaults,
  resolveConfig,
  registryFor,
  DefaultError,
  type PartonUIConfig,
  type PartonUIControls,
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

export {
  default as BaseManager,
  PartonRouter,
  type BaseManagerProps,
  type PartonRouterProps,
} from "./managers/base";

export {
  default as Page,
  usePage,
  PageContext,
  PageProvider,
  layoutFor,
  type PageManagerProps,
} from "./managers/page";

export {
  default as PartonRoutes,
  type PartonRoutesProps,
} from "./managers/routes";

export {
  definePartonPlugin,
  buildRegistry,
  checkRequires,
  APP_PLUGIN_ID,
  type AppLocales,
  type BuildRegistryOptions,
  type CheckedPlugins,
} from "./plugins/registry";
export type {
  Entry,
  Extension,
  ExtensionKind,
  FieldControlExtension,
  FieldControlProps,
  LayoutExtension,
  LayoutProps,
  Lazyish,
  Locales,
  NavExtension,
  ProviderExtension,
  ProviderProps,
  Needs,
  NeedsContext,
  PartonPlugin,
  Problem,
  Registry,
  Requires,
  RouteExtension,
  SlotExtension,
  SlotProps,
  SublayoutExtension,
} from "./plugins/types";
export { schemaHas, holds } from "./plugins/gate";
export { satisfies, validRange, parseVersion } from "./plugins/semver";
export {
  useRegistry,
  useT,
  useNeedsContext,
  useGate,
  useNav,
  useFieldControl,
  RenderExtension,
  type NavEntry,
  type RenderExtensionProps,
} from "./plugins/hooks";
export {
  translate,
  fallbacks,
  partonWords,
  PARTON_NS,
  type Translate,
} from "./i18n";
export {
  loadPlugins,
  pluginOf,
  allowedUrl,
  manifestEntries,
  defaultHost,
  SHARED_GLOBAL,
  type LoadedPlugins,
  type LoadPluginsOptions,
  type PluginFactory,
  type PluginHost,
  type PluginManifest,
  type PluginModule,
  type PluginSource,
  type PluginUrl,
} from "./plugins/loader";
export {
  installShared,
  sharedModules,
  SHARED_SPECIFIERS,
  type SharedSpecifier,
} from "./plugins/shared";
export { PARTON_UI_VERSION } from "./version";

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
