/** Who is signed in, as the app shows it. Tokens never leave the adapter that holds them. */
export interface Session {
  readonly via: "dev" | "oidc";
  readonly subject: string;
  readonly title: string;
  readonly roles: readonly string[];
  /** The purpose the identity provider or the server states for this person; the person may state another. */
  readonly purpose: string | null;
}

export interface Unavailable {
  readonly available: false;
  readonly reason: string;
}

/** A dev server lists who may sign in; an enterprise server never does. */
export interface DevRole {
  readonly name: string;
  readonly title: string;
  readonly roles: readonly string[];
  readonly purpose: string;
  readonly line?: string;
}

export interface DevSignIn {
  readonly kind: "dev";
  readonly available: true;
  readonly roles: readonly DevRole[];
  choose(name: string): Session;
}

export interface OidcSignIn {
  readonly kind: "oidc";
  readonly available: true;
  readonly issuer: string;
  /** Sends the browser to the identity provider. */
  begin(returnTo: string): Promise<void>;
  /** Finishes a redirect back from the identity provider; null when the URL is not one. */
  complete(url: URL): Promise<{ session: Session; returnTo: string } | null>;
}

export type SignInOption = DevSignIn | OidcSignIn;

/** The port: every adapter says whether it can serve this server, and the signed-in one authorizes requests. */
export interface AuthAdapter {
  readonly kind: SignInOption["kind"];
  discover(): Promise<SignInOption | Unavailable>;
  authorization(): Promise<string | null>;
  signOut(): void;
}
