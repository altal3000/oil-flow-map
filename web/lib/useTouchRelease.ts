import { useState } from "react";

/** Recharts keeps a tooltip after a finger lifts; this hides it (and the highlighted dot) until the next touch.
 *  Spread `touch` on the chart's box; pass `off` to Tooltip `active` and to `activeDot`,
 *  and `pin` to Tooltip `position`: under a finger the tooltip sits at the top of the chart, clear of the finger. */
export function useTouchRelease() {
  const [off, setOff] = useState(false);
  const [touched, setTouched] = useState(false);
  return {
    off,
    pin: touched ? PIN : undefined,
    touch: { onTouchStart: () => { setOff(false); setTouched(true); }, onTouchEnd: () => setOff(true) },
  };
}

export const PIN = { y: 0 };
