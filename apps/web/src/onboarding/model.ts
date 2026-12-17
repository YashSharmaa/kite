import type { Output } from "../api/client";

export type Status = Output<"/v1/onboarding/status">;

export const STEPS = [
  { id: "ask", title: "Ask", caps: ["onboarding.request_access"] },
  { id: "connect", title: "Connect", caps: ["onboarding.connect", "onboarding.access", "onboarding.approve_source"] },
  { id: "read", title: "Read the systems", caps: ["onboarding.discover", "onboarding.profile"] },
  { id: "confirm", title: "Confirm what Kite understood", caps: ["onboarding.propose", "onboarding.decide", "onboarding.recognise"] },
  { id: "load", title: "Preview and load", caps: ["onboarding.preview", "onboarding.load"] },
  { id: "answer", title: "First answer", caps: ["onboarding.answer"] },
  { id: "sign", title: "Signing keys for policies", caps: [] },
] as const;
export type StepId = (typeof STEPS)[number]["id"];

/** Which step the server's `next` points at. */
export function stepOf(status: Status | undefined): StepId {
  if (!status) return "ask";
  if (status.waiting.length) return "connect";
  const cap = status.next.capability;
  return STEPS.find((s) => (s.caps as readonly string[]).includes(cap ?? ""))?.id ?? "answer";
}
