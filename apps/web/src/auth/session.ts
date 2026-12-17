import { useSyncExternalStore } from "react";
import { type CallerHeaders, kiteClient } from "../api/client";
import { devAuth } from "./dev";
import { oidcAuth } from "./oidc";
import type { AuthAdapter, Session, SignInOption, Unavailable } from "./port";

interface State {
  readonly session: Session | null;
  /** The purpose the person states now; null means the session's own. */
  readonly stated: string | null;
}

const adapters: readonly AuthAdapter[] = [oidcAuth(), devAuth()];
let active: AuthAdapter | null = null;
let state: State = { session: null, stated: null };
const listeners = new Set<() => void>();

function set(next: State) {
  state = next;
  for (const l of listeners) l();
}

export const auth = {
  adapters,
  signedIn(adapter: AuthAdapter, session: Session) {
    active = adapter;
    set({ session, stated: null });
  },
  signOut() {
    active?.signOut();
    active = null;
    set({ session: null, stated: null });
  },
  statePurpose(purpose: string | null) {
    const p = purpose?.trim() || null;
    set({ ...state, stated: p === state.session?.purpose ? null : p });
  },
  purpose(): string | null {
    return state.stated ?? state.session?.purpose ?? null;
  },
  subscribe(listener: () => void) {
    listeners.add(listener);
    return () => listeners.delete(listener);
  },
  snapshot: () => state,
};

const caller: CallerHeaders = {
  authorization: async () => (active ? active.authorization() : null),
  purpose: () => auth.purpose(),
};

export const kite = kiteClient(caller);

export function useAuth(): State & { purpose: string | null } {
  const s = useSyncExternalStore(auth.subscribe, auth.snapshot);
  return { ...s, purpose: s.stated ?? s.session?.purpose ?? null };
}

export type Found = { readonly adapter: AuthAdapter; readonly option: SignInOption | Unavailable };

/** What each sign-in adapter offers on this server, asked once. */
export const signInOptions = {
  queryKey: ["sign-in options"],
  queryFn: (): Promise<Found[]> => Promise.all(adapters.map(async (adapter) => ({ adapter, option: await adapter.discover() }))),
  staleTime: Infinity,
} as const;
