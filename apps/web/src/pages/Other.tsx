import { getRouteApi, Link, useNavigate } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { auth } from "../auth/session";
import { useJourneys } from "../shell/Shell";

/** Screens that this version does not have yet say so instead of pretending. */
export function NotYet({ title }: { readonly title: string }) {
  return (
    <section className="not-yet" aria-labelledby="not-yet-title">
      <h1 id="not-yet-title">{title}</h1>
      <p>This screen is not in this version of Kite yet.</p>
      <p className="muted">
        Today answers your first question and opens every figure down to its source records. <Link to="/">Back to Today</Link>
      </p>
    </section>
  );
}

const journeyRoute = getRouteApi("/journeys/$namespace/$name/$index");

export function JourneyPage() {
  const { namespace, name, index } = journeyRoute.useParams();
  const journeys = useJourneys();
  const j = journeys.data?.find((x) => x.usecase === `${namespace}/${name}` && x.index === Number(index));
  if (journeys.isPending) return <p className="muted">Reading your journeys…</p>;
  if (!j) return <NotYet title="Journey" />;
  return (
    <section className="journey" aria-labelledby="journey-title">
      <h1 id="journey-title">{j.name}</h1>
      <p className="muted">
        A journey of <span className="key">{j.usecase}</span>. Its steps, as the use case names them:
      </p>
      <ol className="journey__steps">
        {j.steps.map((s) => (
          <li key={s.title}>
            {s.title} <span className="key">{s.capability}</span>
          </li>
        ))}
      </ol>
    </section>
  );
}

/** Where the identity provider sends the browser back after sign-in. */
export function Callback() {
  const navigate = useNavigate();
  const [problem, setProblem] = useState<string | null>(null);
  useEffect(() => {
    let live = true;
    (async () => {
      for (const adapter of auth.adapters) {
        const option = await adapter.discover();
        if (!option.available || option.kind !== "oidc") continue;
        const done = await option.complete(new URL(location.href));
        if (!live) return;
        if (done) {
          auth.signedIn(adapter, done.session);
          await navigate({ to: done.returnTo.startsWith("/") ? done.returnTo : "/", replace: true });
          return;
        }
      }
      if (live) setProblem("This page only finishes a sign-in, and there is none to finish.");
    })().catch((e: unknown) => live && setProblem(e instanceof Error ? e.message : "The sign-in could not be finished."));
    return () => {
      live = false;
    };
  }, [navigate]);
  return (
    <main className="sign-in">
      <div className="sign-in__sheet" role={problem ? "alert" : "status"}>
        <h1>{problem ? "Sign-in not finished" : "Finishing sign-in…"}</h1>
        {problem && (
          <>
            <p>{problem}</p>
            <Link to="/" className="button">
              Sign in again
            </Link>
          </>
        )}
      </div>
    </main>
  );
}
