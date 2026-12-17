import { describe, expect, it } from "vitest";
import { KiteError, kiteClient, PURPOSE_HEADER } from "./client";

function server(status: number, body: unknown, seen: Request[]): typeof fetch {
  return async (input, init) => {
    const request = input instanceof Request ? input : new Request(input, init);
    seen.push(request);
    return new Response(JSON.stringify(body), {
      status,
      headers: { "content-type": status < 400 ? "application/json" : "application/problem+json" },
    });
  };
}

const caller = { authorization: async () => "Bearer navigator", purpose: () => "care.coordination" };

describe("typed client", () => {
  it("posts to the capability with the caller's sign-in and stated purpose", async () => {
    const seen: Request[] = [];
    const kite = kiteClient(caller, { baseUrl: "http://kite.test", fetch: server(200, { facts: [], later: {} }, seen) });
    const facts = await kite.call("/v1/graph/facts", { predicates: ["https://example.test/v#status"], limit: 5 });
    expect(facts.facts).toEqual([]);
    const [request] = seen;
    expect(request?.method).toBe("POST");
    expect(new URL(request!.url).pathname).toBe("/v1/graph/facts");
    expect(request?.headers.get("authorization")).toBe("Bearer navigator");
    expect(request?.headers.get(PURPOSE_HEADER)).toBe("care.coordination");
    expect(await request?.json()).toEqual({ predicates: ["https://example.test/v#status"], limit: 5 });
  });

  it("turns a refusal into a KiteError that keeps the server's words", async () => {
    const problem = {
      type: "urn:kite:error:denied",
      title: "denied",
      status: 403,
      detail: "metrics.query is not permitted",
      errors: { policies: ["quillmark/walls"], roles: ["privacy-officer"] },
    };
    const kite = kiteClient(caller, { baseUrl: "http://kite.test", fetch: server(403, problem, []) });
    const error = await kite.call("/v1/metrics/query", { model: "m" }).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(KiteError);
    expect((error as KiteError).refused).toBe(true);
    expect((error as KiteError).capability).toBe("metrics.query");
    expect((error as KiteError).problem).toEqual(problem);
    expect((error as KiteError).helpers).toEqual(["privacy-officer"]);
  });
});
