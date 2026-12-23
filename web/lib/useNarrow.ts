import { useSyncExternalStore } from "react";

const NARROW = "(max-width: 767px)";

/** True on phone-width screens (below Tailwind's md), kept in step with resizing. */
export function useNarrow() {
  return useSyncExternalStore(
    (cb) => { const m = matchMedia(NARROW); m.addEventListener("change", cb); return () => m.removeEventListener("change", cb); },
    () => matchMedia(NARROW).matches, () => false);
}
