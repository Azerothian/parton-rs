import React from "react";
import { DefaultError, PartonUIConfigContext } from "../managers/config";

export interface ErrorControlProps {
  error: Error;
  /** try again (a refetch), when the failure may pass */
  retry?: () => void;
  [key: string]: unknown;
}

/** The configured `controls.Error` (default: the message). */
export default function ErrorControl(props: ErrorControlProps) {
  const ui = React.useContext(PartonUIConfigContext);
  const Component = ui.controls.Error ?? DefaultError;
  return <Component {...props} />;
}
