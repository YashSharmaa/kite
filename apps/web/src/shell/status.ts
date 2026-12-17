import { useSyncExternalStore } from "react";

export type Verdict = "holds" | "look_again" | "no_longer";

export interface Live {
  /** What the page holds and is told about when it changes. */
  readonly holding: string;
  readonly verdict: Verdict | "asking" | "lost";
  readonly at: string | null;
  readonly changes: number;
  /** The purpose it was assembled for. */
  readonly purpose: string | null;
}

interface Status {
  readonly goodUntil: string | null;
  readonly live: Live | null;
}

let status: Status = { goodUntil: null, live: null };
const listeners = new Set<() => void>();

export const pageStatus = {
  set(patch: Partial<Status>) {
    status = { ...status, ...patch };
    for (const l of listeners) l();
  },
  subscribe(l: () => void) {
    listeners.add(l);
    return () => listeners.delete(l);
  },
  snapshot: () => status,
};

export const usePageStatus = () => useSyncExternalStore(pageStatus.subscribe, pageStatus.snapshot);
