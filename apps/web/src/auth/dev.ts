import type { AuthAdapter, DevRole, DevSignIn, Session, Unavailable } from "./port";

function isRole(value: unknown): value is DevRole {
  const r = value as Partial<DevRole> | null;
  return (
    typeof r?.name === "string" && typeof r.title === "string" && Array.isArray(r.roles) && typeof r.purpose === "string"
  );
}

/** Development sign-in: only where the server itself lists who may sign in (GET /sign-in). */
export function devAuth(fetcher: typeof fetch = fetch): AuthAdapter {
  let token: string | null = null;
  return {
    kind: "dev",
    async discover(): Promise<DevSignIn | Unavailable> {
      let response: Response;
      try {
        response = await fetcher("/sign-in", { headers: { accept: "application/json" } });
      } catch {
        return { available: false, reason: "Kite could not be reached" };
      }
      const body: unknown = response.ok ? await response.json().catch(() => null) : null;
      if (!Array.isArray(body) || !body.every(isRole) || body.length === 0) {
        return { available: false, reason: "this server is not a development server" };
      }
      const roles: readonly DevRole[] = body;
      return {
        kind: "dev",
        available: true,
        roles,
        choose(name: string): Session {
          const role = roles.find((r) => r.name === name);
          if (!role) throw new Error(`${name} is not offered by this server`);
          token = role.name;
          return { via: "dev", subject: role.name, title: role.title, roles: role.roles, purpose: role.purpose };
        },
      };
    },
    async authorization() {
      return token ? `Bearer ${token}` : null;
    },
    signOut() {
      token = null;
    },
  };
}
