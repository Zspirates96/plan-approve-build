// OpenCode web-UI session links (client side).
//
// `opencode serve` serves a password-protected web UI on the SAME origin as
// its HTTP API. A session deep link is
//
//     <origin>/server/<serverKey>/session/<sessionId>
//
// where `serverKey` is the base64url (unpadded) of the server URL the web app
// knows itself by. The app registers its single server as `location.origin`
// (verified against opencode v2.4.5's bundled web app), so the key MUST be
// computed from the same origin the link is opened with — a mismatched key
// renders a blank page upstream (anomalyco/opencode#61776). That is also why
// a machine-local url (`localhost`, or Docker's `host.docker.internal` alias,
// which a browser can never resolve) has to be rewritten to the host the
// dashboard was opened with (the page's hostname — Tailscale/LAN/DNS names
// alike) BEFORE the key is computed: the rewritten origin is what the browser
// will see as `location.origin`.
//
// The dashboard never embeds the server PASSWORD in a URL. A click normally
// exchanges it for a session credential instead: the same-origin proxy
// (app/api/servers/session-token/route.ts) walks OpenCode's pairing API
// (POST /api/pair with the password, then GET /auth/connect/<code> for a
// session token), and the token rides the link as an `auth_token` query
// parameter — the web app consumes it at startup and strips it from the
// address bar, so the session opens SIGNED IN. When the exchange is
// impossible or fails (no stored password, a server without the pairing
// API, a stale password) the plain deep link opens into the web UI's
// sign-in panel instead — the Copy-password button beside the link covers
// pasting the password there (and a signed-in browser stays signed in for
// later visits).

/** Hosts that only resolve on the machine itself. */
const LOOPBACK_HOSTS = new Set(["localhost", "127.0.0.1", "::1", "[::1]", "0.0.0.0"]);

/** Docker/Podman's "the machine I run on" aliases — a BROWSER can never
 *  resolve these (they exist inside containers), so a configured url using
 *  one is unreachable from the dashboard's clients and must be rewritten. */
const CONTAINER_HOST_ALIASES = new Set(["host.docker.internal", "host.containers.internal"]);

/** True when a URL hostname is loopback-only (unreachable from other machines). */
export function isLoopbackHost(hostname: string): boolean {
  return LOOPBACK_HOSTS.has(hostname.toLowerCase());
}

/** base64url without padding — matches the web app's own server-key encoder. */
export function base64UrlEncode(text: string): string {
  // Origins are ASCII (scheme://host:port), so btoa is safe here.
  return btoa(text)
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/g, "");
}

/**
 * The web-UI deep link for one session, or null when the server url is not a
 * usable http(s) url. A machine-local configured host (loopback, or a
 * Docker "host machine" alias the browser can never resolve) is swapped for
 * `linkHost` — the dashboard's own page hostname, i.e. the address the user
 * reached the dashboard from, which the OpenCode server (same machine) is
 * reachable at. With no page signal (dashboard opened on loopback) a loopback
 * url stays as-is and a container alias becomes `localhost` (the best
 * reachable guess on the machine itself). The server key is computed from the
 * FINAL origin, per the note above.
 */
export function buildSessionUrl(
  serverUrl: string,
  sessionId: string,
  linkHost: string | null,
): string | null {
  let url: URL;
  try {
    url = new URL(serverUrl.trim());
  } catch {
    return null;
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") return null;
  if (!sessionId) return null;

  const hostname = url.hostname.toLowerCase();
  let host = url.hostname;
  if (isLoopbackHost(hostname) || CONTAINER_HOST_ALIASES.has(hostname)) {
    if (linkHost !== null && linkHost !== "") {
      host = linkHost;
    } else if (!isLoopbackHost(hostname)) {
      host = "localhost";
    }
  }
  const port = url.port ? `:${url.port}` : "";
  const origin = `${url.protocol}//${host}${port}`;

  return `${origin}/server/${base64UrlEncode(origin)}/session/${encodeURIComponent(sessionId)}`;
}

/**
 * Append the `auth_token` credential to a built deep link (issue #7): the
 * OpenCode web app reads the parameter at startup, uses it as the server
 * credential, and removes it from the address bar before rendering. The
 * value is STANDARD Base64 (the route builds it that way); URLSearchParams
 * does the percent-encoding — a bare `+` in the value would otherwise
 * decode as a space (and `=`/`/` need their escapes too). Returns null when
 * the link itself is not parseable (the caller keeps the plain link).
 */
export function appendAuthToken(
  sessionUrl: string,
  authToken: string,
): string | null {
  try {
    const url = new URL(sessionUrl);
    url.searchParams.set("auth_token", authToken);
    return url.toString();
  } catch {
    return null;
  }
}

/**
 * Exchange the server password for a single-use OpenCode session token via
 * the dashboard's same-origin proxy (app/api/servers/session-token/route.ts)
 * — the browser cannot reach the OpenCode server cross-origin (CORS), and
 * the password must not ride a URL. Returns the standard-Base64 `auth_token`
 * value, or null whenever the exchange is impossible or fails: no password
 * configured, unreachable server, a stale password, or a server without the
 * pairing API. Callers fall back to the plain deep link + sign-in flow on
 * null. The token is never stored, logged, or reused — a fresh one is minted
 * per click.
 */
export async function fetchSessionAuthToken(
  serverUrl: string,
  password: string | undefined,
): Promise<string | null> {
  if (!password) return null;
  try {
    const res = await fetch("/api/servers/session-token", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ url: serverUrl, password }),
      cache: "no-store",
    });
    if (!res.ok) return null;
    const data = (await res.json()) as { authToken?: unknown };
    return typeof data.authToken === "string" && data.authToken !== ""
      ? data.authToken
      : null;
  } catch {
    return null;
  }
}

/**
 * Copy text to the clipboard. `navigator.clipboard` only exists in secure
 * contexts — a dashboard opened over plain http on a LAN ip is NOT one — so
 * the legacy execCommand path (which must run synchronously inside the click
 * handler) is taken first when the async API is missing, and as a last resort
 * when a write is rejected. Returns success.
 */
export async function copyText(text: string): Promise<boolean> {
  if (!navigator.clipboard || typeof navigator.clipboard.writeText !== "function") {
    return legacyCopy(text);
  }
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    return legacyCopy(text);
  }
}

function legacyCopy(text: string): boolean {
  const previousFocus = document.activeElement;
  const field = Object.assign(document.createElement("textarea"), { value: text });
  field.setAttribute("readonly", "");
  field.style.cssText = "position:fixed;inset-block-start:0;opacity:0";
  document.body.append(field);
  field.select();
  try {
    return document.execCommand("copy");
  } finally {
    field.remove();
    // Selecting the temporary field can move focus; restore it either way.
    (previousFocus as HTMLElement | null)?.focus?.({ preventScroll: true });
  }
}
