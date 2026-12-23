import { useState } from "react";

/** Recharts keeps a tooltip after a finger lifts; this hides it (and the highlighted dot) until the next touch.
 *  Spread `touch` on the chart's box; pass `off` to Tooltip `active` and to `activeDot`. */
export function useTouchRelease() {
  const [off, setOff] = useState(false);
  return { off, touch: { onTouchStart: () => setOff(false), onTouchEnd: () => setOff(true) } };
}
