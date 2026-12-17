import { useEffect, useSyncExternalStore } from "react";

const KEPT = "kite.samples.open";

/** Whether the reader wants core samples open: closed by default, kept per browser once someone opens them. */
let open = (() => {
  try {
    return globalThis.localStorage?.getItem(KEPT) === "1";
  } catch {
    return false;
  }
})();
let shown = 0;
const listeners = new Set<() => void>();
const tell = () => listeners.forEach((l) => l());

export const samples = {
  setOpen(next: boolean) {
    open = next;
    try {
      globalThis.localStorage?.setItem(KEPT, next ? "1" : "0");
    } catch {
      /* a browser that keeps nothing still opens them for this visit */
    }
    tell();
  },
  subscribe(l: () => void) {
    listeners.add(l);
    return () => listeners.delete(l);
  },
};

export const useSamplesOpen = () => useSyncExternalStore(samples.subscribe, () => open);

/** Whether any open core sample is on the page now, so its legend shows only beside one. */
export const useSampleShown = () => useSyncExternalStore(samples.subscribe, () => shown > 0);

/** Counts this core sample as shown while it is open. */
export function useShowing(showing: boolean) {
  useEffect(() => {
    if (!showing) return;
    shown += 1;
    tell();
    return () => {
      shown -= 1;
      tell();
    };
  }, [showing]);
}
