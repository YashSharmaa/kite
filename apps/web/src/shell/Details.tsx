import type { ReactNode } from "react";

/** Catalogue numbers and other machine detail, one level below what a person reads. */
export function Details({ children, label = "Details" }: { readonly children: ReactNode; readonly label?: string }) {
  return (
    <details className="details">
      <summary>{label}</summary>
      <div className="details__body">{children}</div>
    </details>
  );
}
