import React from "react";

export interface ExtensionErrorInfo {
  /** the plugin whose component failed (`app` for the config's own) */
  plugin?: string;
  /** the extension id, e.g. `sublayout:app//sublayouts/text` */
  extension?: string;
  componentStack?: string;
}

export interface ExtensionBoundaryProps {
  /** what failed, for `onError` */
  info?: Omit<ExtensionErrorInfo, "componentStack">;
  /** a change of this clears a caught error (e.g. the page's path) */
  resetKey?: unknown;
  /** rendered instead of the children after a throw */
  fallback: (error: Error) => React.ReactNode;
  onError?: (error: Error, info: ExtensionErrorInfo) => void;
  children?: React.ReactNode;
}

interface State {
  error: Error | undefined;
  resetKey: unknown;
}

/**
 * Keeps one extension's failure (a throw while rendering, a lazy chunk that
 * would not load) to its own place: the rest of the page still renders.
 */
export class ExtensionBoundary extends React.Component<
  ExtensionBoundaryProps,
  State
> {
  state: State = { error: undefined, resetKey: this.props.resetKey };

  static getDerivedStateFromError(e: unknown): Partial<State> {
    return { error: e instanceof Error ? e : new Error(String(e)) };
  }

  static getDerivedStateFromProps(
    props: ExtensionBoundaryProps,
    state: State,
  ): Partial<State> | null {
    if (props.resetKey !== state.resetKey) {
      return { error: undefined, resetKey: props.resetKey };
    }
    return null;
  }

  componentDidCatch(error: Error, info: React.ErrorInfo) {
    this.props.onError?.(error, {
      ...this.props.info,
      componentStack: info.componentStack ?? undefined,
    });
  }

  render() {
    if (this.state.error) return this.props.fallback(this.state.error);
    return this.props.children;
  }
}
