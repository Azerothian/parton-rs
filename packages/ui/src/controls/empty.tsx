import React from "react";
import { PartonUIConfigContext } from "../managers/config";
import { PARTON_NS, translate } from "../i18n";

export function DefaultEmpty() {
  const ui = React.useContext(PartonUIConfigContext);
  return <>{translate(ui.registry.locales, ui.locale, PARTON_NS, "empty")}</>;
}

/** The configured `controls.Empty`: a list or a page with nothing in it. */
export default function Empty(props: Record<string, unknown>) {
  const ui = React.useContext(PartonUIConfigContext);
  const Component = ui.controls.Empty;
  return <Component {...props} />;
}
