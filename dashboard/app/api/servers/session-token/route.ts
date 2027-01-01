import { NextRequest, NextResponse } from "next/server";

// Session-token exchange for the OpenCode web-UI session links
// (components/stage-sessions.tsx): the dashboard mints a single-use session
// credential for a configured server and hands it to the link as an
// `auth_token` query parameter, so the web UI opens SIGNED IN instead of
// asking for the server password. Same-origin proxy pattern (see
// ./test/route.ts): the browser never talks to the OpenCode server directly
// (CORS), and the server PASSWORD itself never rides a URL — only the
// exchanged session token does.
//
// Flow (OpenCode server API):
//   POST /api/pair             (HTTP Basic) -> { code }   single-use, short TTL
//   GET  /auth/connect/<code>  (JSON accept) -> { token } session credential
// The token is returned as a standard-Base64 `opencode:<token>` value — the
// shape the web app's `auth_token` parameter expects (it reads the parameter
// with URLSearchParams and strips it from the address bar).
//
// The route accepts ONLY the configured server url + password (the same body
// the other server proxies take); there is deliberately no redirect/target
// parameter — the client builds the final URL itself, so the route can never
// become an open redirect.
//
// SECURITY: never log the password, the pairing code, or the session token.

const BASIC = (password: string) =>
  `Basic ${Buffer.from(`opencode:${password}`).toString("base64")}`;

const TIMEOUT_MS = 8000;

function validUrl(raw: unknown): URL | null {
  if (typeof raw !== "string" || !raw.trim()) return null;
  try {
    const url = new URL(raw.trim());
    return url.protocol === "http:" || url.protocol === "https:" ? url : null;
  } catch {
    return null;
  }
}

/** Unwrap the usual OpenCode `{ data: ... }` envelope when present. */
function unwrap(payload: unknown): unknown {
  return payload && typeof payload === "object" && "data" in payload
    ? (payload as { data: unknown }).data
    : payload;
}

export async function POST(req: NextRequest) {
  let body: { url?: unknown; password?: unknown };
  try {
    body = await req.json();
  } catch {
    return NextResponse.json({ error: "invalid body" }, { status: 400 });
  }

  const url = validUrl(body.url);
  if (!url) {
    return NextResponse.json(
      { error: "url must be an http(s) URL" },
      { status: 400 },
    );
  }
  const password = typeof body.password === "string" ? body.password : "";
  if (!password) {
    // Nothing to exchange with — the client falls back to the plain deep
    // link (and its sign-in panel) on any error.
    return NextResponse.json(
      { error: "server has no configured password — nothing to exchange" },
      { status: 400 },
    );
  }

  try {
    // 1. Mint a single-use pairing code (Basic auth: the server password).
    const pairRes = await fetch(`${url.origin}/api/pair`, {
      method: "POST",
      headers: { authorization: BASIC(password) },
      cache: "no-store",
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    if (pairRes.status === 401) {
      return NextResponse.json(
        {
          error:
            "rejected (401) — wrong password? opencode serve prints a NEW random password on every restart.",
        },
        { status: 401 },
      );
    }
    if (!pairRes.ok) {
      // A server without the pairing routes answers 404/405 (or the policy
      // denies pairing with 403) — the client falls back to the plain deep
      // link + its sign-in flow.
      return NextResponse.json(
        { error: `server answered ${pairRes.status}` },
        { status: 502 },
      );
    }
    const pair = unwrap(await pairRes.json()) as { code?: unknown } | null;
    const code = typeof pair?.code === "string" ? pair.code : "";
    if (!code) {
      return NextResponse.json(
        { error: "server returned no pairing code" },
        { status: 502 },
      );
    }

    // 2. Redeem the code for a session token. `Accept: application/json`
    //    makes the server answer with the token instead of the browser
    //    cookie/redirect flow — this exchange is server-to-server here.
    const connectRes = await fetch(
      `${url.origin}/auth/connect/${encodeURIComponent(code)}`,
      {
        headers: { accept: "application/json" },
        cache: "no-store",
        signal: AbortSignal.timeout(TIMEOUT_MS),
      },
    );
    if (!connectRes.ok) {
      return NextResponse.json(
        { error: `connect answered ${connectRes.status}` },
        { status: 502 },
      );
    }
    const session = unwrap(await connectRes.json()) as
      | { token?: unknown }
      | null;
    const token = typeof session?.token === "string" ? session.token : "";
    if (!token) {
      return NextResponse.json(
        { error: "server returned no session token" },
        { status: 502 },
      );
    }

    // Standard Base64 (NOT base64url — that one is for the server-key path
    // segment): the web app decodes `auth_token` against the Basic-auth
    // `opencode:<credential>` shape. The response carries a fresh credential
    // per click — never cache it.
    return NextResponse.json(
      { authToken: Buffer.from(`opencode:${token}`).toString("base64") },
      { headers: { "cache-control": "no-store" } },
    );
  } catch (err) {
    return NextResponse.json(
      {
        error: `unreachable: ${err instanceof Error ? err.message : String(err)}`,
      },
      { status: 502 },
    );
  }
}