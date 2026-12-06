import React from "react";
import { PartonUIConfigContext } from "../managers/config";
import { PARTON_NS, translate } from "../i18n";

export function Default404() {
  const ui = React.useContext(PartonUIConfigContext);
  return (
    <>{translate(ui.registry.locales, ui.locale, PARTON_NS, "notFound")}</>
  );
}

/** The configured `controls.F404`. */
export default function FileNotFound(props: Record<string, unknown>) {
  const partonUIContext = React.useContext(PartonUIConfigContext);
  const Component = partonUIContext.controls.F404;
  return <Component {...props} />;
}
