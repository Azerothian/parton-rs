import React from "react";
import { PartonUIConfigContext } from "../managers/config";
import { PARTON_NS, translate } from "../i18n";

export function DefaultLoader() {
  const ui = React.useContext(PartonUIConfigContext);
  return <>{translate(ui.registry.locales, ui.locale, PARTON_NS, "loading")}</>;
}

/** The configured `controls.Loader`. */
export default function Loader(props: Record<string, unknown>) {
  const partonUIContext = React.useContext(PartonUIConfigContext);
  const Component = partonUIContext.controls.Loader;
  return <Component {...props} />;
}
