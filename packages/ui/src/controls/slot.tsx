import { usePartonUIConfig } from "../managers/config";
import { usePage } from "../managers/page";
import { RenderExtension, useGate } from "../plugins/hooks";

export interface SlotProps {
  /** the slot name the plugins' `slot` extensions name */
  name: string;
  /** given to every entry (with `page`) */
  [key: string]: unknown;
}

/**
 * Renders every `slot` extension for `name` whose `needs` hold, by `order`
 * then extension id, each in its own error boundary. Entries get the props
 * given here and `page` (when inside a page).
 */
export default function Slot(props: SlotProps) {
  const { name, ...rest } = props;
  const { registry } = usePartonUIConfig();
  const gate = useGate();
  const { page } = usePage();
  const entries = (registry.slots.get(name) ?? []).filter(gate);
  return (
    <>
      {entries.map((e) => (
        <RenderExtension
          key={e.extensionId}
          entry={e}
          resetKey={page?.webPath}
          props={{ ...rest, page }}
        />
      ))}
    </>
  );
}
