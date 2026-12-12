import React, {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
} from "react";
import { useLocation, useNavigate } from "react-router";
import { useQuery } from "../data";
import {
  getCurrentUserQuery,
  getCurrentUserResult,
  type CurrentUser,
} from "../logic/user";
import { usePartonUIConfig } from "./config";
import type { LoginUser } from "../client";
import Loader from "../controls/loader";

export interface AuthContextValue {
  /** the signed-in user, from `classMethods.User.getCurrentUser` */
  user: CurrentUser | undefined;
  /** the current-user query is still loading */
  loading: boolean;
  /** the current-user query failed (the caller is not known to be anonymous) */
  error: Error | undefined;
  /**
   * Local login (`POST /auth.api/login`). Then the schema is reloaded (the
   * role decides it) and every query refetched.
   */
  login: (username: string, password: string) => Promise<LoginUser>;
  /** `POST /auth.api/logout`, then the schema is reloaded. */
  logout: () => Promise<void>;
  /** Sends the browser to the OIDC login, back to `returnTo` (default: here). */
  loginWithRedirect: (returnTo?: string) => void;
  /**
   * Logs out (`POST /auth.api/logout`), then sends the browser where the
   * server says: the OIDC provider's end-session URL (ending its session
   * too) when configured, else `/`.
   */
  logoutWithRedirect: () => Promise<void>;
}

const AuthContext = createContext<AuthContextValue>({
  user: undefined,
  loading: false,
  error: undefined,
  login: () => Promise.reject(new Error("AuthManager is missing")),
  logout: () => Promise.reject(new Error("AuthManager is missing")),
  loginWithRedirect: () => {},
  logoutWithRedirect: () => Promise.reject(new Error("AuthManager is missing")),
});

export interface AuthManagerProps {
  /** where to send a caller who is not signed in (omit: anonymous allowed) */
  to?: string;
  children?: React.ReactNode;
}

/**
 * The signed-in user and login / logout for its children (`controls.Loader`
 * until the first answer). With `to`, a caller the server says is not
 * signed in is sent there (inside the router); a failed current-user query
 * is not taken as anonymous (no redirect; see `error`).
 */
export function AuthManager(props: AuthManagerProps) {
  const { to } = props;
  const location = useLocation();
  const navigate = useNavigate();
  const { client, reloadSchema } = usePartonUIConfig();
  const result = useQuery(getCurrentUserQuery);
  const user = getCurrentUserResult(result);
  const loading = result.isLoading;
  const error = result.error ?? undefined;

  useEffect(() => {
    if (to && result.isSuccess && !user && location.pathname !== to) {
      navigate(to, { replace: true });
    }
  }, [to, result.isSuccess, user, location.pathname, navigate]);

  const locationRef = useRef(location);
  locationRef.current = location;

  const login = useCallback(
    async (username: string, password: string) => {
      const u = await client.login(username, password);
      await reloadSchema();
      return u;
    },
    [client, reloadSchema],
  );
  const logout = useCallback(async () => {
    await client.logout();
    await reloadSchema();
  }, [client, reloadSchema]);
  const loginWithRedirect = useCallback(
    (returnTo?: string) => {
      const loc = locationRef.current;
      window.location.assign(
        client.loginUrl(returnTo ?? `${loc.pathname}${loc.search}`),
      );
    },
    [client],
  );
  const logoutWithRedirect = useCallback(async () => {
    const to = await client.logout();
    window.location.assign(to ?? "/");
  }, [client]);

  const value = useMemo<AuthContextValue>(
    () => ({
      user,
      loading,
      error,
      login,
      logout,
      loginWithRedirect,
      logoutWithRedirect,
    }),
    [
      user,
      loading,
      error,
      login,
      logout,
      loginWithRedirect,
      logoutWithRedirect,
    ],
  );

  if (loading && !user) {
    return <Loader />;
  }
  return (
    <AuthContext.Provider value={value}>{props.children}</AuthContext.Provider>
  );
}

export function useAuth() {
  return useContext(AuthContext);
}
