/** What `/healthz` says: liveness, each worker's state, and which definitions this copy serves. */
export interface Worker {
  readonly status: string;
  readonly detail: string;
  readonly lag_s: number | null;
  readonly last_progress: string | null;
  readonly restarts: number;
}
export interface Liveness {
  readonly status: string;
  readonly workers: Readonly<Record<string, Worker>>;
  readonly definitions?: string;
}

export interface Definitions {
  readonly head: string | null;
  readonly lastGood: string | null;
  readonly refused: string | null;
  readonly reason: string | null;
}

/** "definitions: head X", or "definitions: last good X, head Y refused (reason)". */
export function definitionsOf(line: string | undefined): Definitions | null {
  if (!line) return null;
  const refused = /last good (\S+), head (\S+) refused(?: \((.*)\))?/.exec(line);
  if (refused) return { head: refused[2]!, lastGood: refused[1]!, refused: refused[2]!, reason: refused[3] ?? null };
  const head = /head (\S+)/.exec(line);
  return { head: head?.[1] ?? null, lastGood: null, refused: null, reason: null };
}

export async function liveness(signal?: AbortSignal, fetcher: typeof fetch = fetch): Promise<Liveness> {
  const r = await fetcher("/healthz", { headers: { accept: "application/json" }, ...(signal ? { signal } : {}) });
  if (!r.ok) throw new Error(`/healthz answered ${r.status}`);
  return (await r.json()) as Liveness;
}
