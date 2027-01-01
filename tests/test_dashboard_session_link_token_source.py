"""Static pins for the OpenCode session-link direct-open handoff (issue #7).

The live suite (``tests/live/``) is gated behind ``PAB_LIVE``; these source-
level pins keep the dashboard contract verifiable server-free, exactly how
the other dashboard changes are protected (see
``tests/test_dashboard_auto_model_selection.py``):

- the session-token route (``app/api/servers/session-token/route.ts``) walks
  OpenCode's pairing API (``POST /api/pair`` with Basic auth, then
  ``GET /auth/connect/<code>`` with a JSON accept), unwraps the ``{ data }``
  envelope, validates the code/token, answers with a STANDARD-Base64
  ``opencode:<token>`` ``auth_token`` value, times out, is no-store, and
  never logs a secret; it accepts only the configured server url + password
  (no redirect target — the route can never become an open redirect);
- ``lib/session-links.ts`` keeps ``buildSessionUrl`` as the pure deep-link
  builder and adds ``appendAuthToken`` (URLSearchParams on the BUILT link —
  standard Base64's ``+`` must not decode as a space) + the client fetch
  wrapper for the proxy route; the opening comment documents the exchange +
  fallback instead of the old "always the password panel" claim;
- ``components/stage-sessions.tsx`` keeps the anchor's ``href`` the PLAIN
  deep link (native keyboard/middle-click/copy-link behavior), intercepts
  only unmodified primary clicks, opens the tab SYNCHRONOUSLY inside the
  gesture (mobile popup blockers), and falls back to the plain link whenever
  the exchange is impossible or fails; the tooltip no longer claims every
  open asks for the password, and no secret touches localStorage.
"""

from __future__ import annotations

from pathlib import Path

_DASHBOARD = Path(__file__).resolve().parents[1] / "dashboard"
_SESSION_TOKEN_ROUTE = (
    _DASHBOARD / "app" / "api" / "servers" / "session-token" / "route.ts"
)
_SESSION_LINKS = _DASHBOARD / "lib" / "session-links.ts"
_STAGE_SESSIONS = _DASHBOARD / "components" / "stage-sessions.tsx"


def test_session_token_route_walks_the_pairing_api() -> None:
    """The proxy mints a single-use pairing code (Basic auth) and redeems it
    for a session token (JSON accept), unwraps the OpenCode envelope, and
    answers with the standard-Base64 ``opencode:<token>`` credential."""
    source = _SESSION_TOKEN_ROUTE.read_text(encoding="utf-8")
    # The two pairing steps + the auth shape of the first call.
    assert "/api/pair" in source
    assert "/auth/connect/" in source
    assert "Basic ${Buffer.from(`opencode:${password}`)" in source
    # The redeem call asks for JSON (the server's token answer, not the
    # browser cookie/redirect flow).
    assert 'accept: "application/json"' in source
    # Both calls are bounded and uncached; the response is too (it carries a
    # fresh credential per click).
    assert "AbortSignal.timeout(" in source
    assert 'cache: "no-store"' in source
    assert '"cache-control": "no-store"' in source
    # The usual OpenCode `{ data: ... }` envelope is unwrapped on both.
    assert '"data" in payload' in source
    # The code AND the token are validated non-empty before use.
    assert "if (!code)" in source
    assert "if (!token)" in source
    # STANDARD Base64 (base64url is for the server-key path segment, not
    # this credential): the web app decodes `auth_token` against the Basic
    # `opencode:<credential>` shape.
    assert 'Buffer.from(`opencode:${token}`).toString("base64")' in source
    assert "toString(\"base64url\")" not in source
    # No secret (password, pairing code, session token) ever reaches a log.
    assert "console." not in source


def test_session_token_route_has_no_redirect_target() -> None:
    """The route accepts ONLY the configured server url + password (the same
    body the other server proxies take) and never redirects the browser —
    the client builds the final URL itself, so the route cannot become an
    open redirect."""
    source = _SESSION_TOKEN_ROUTE.read_text(encoding="utf-8")
    assert "body: { url?: unknown; password?: unknown }" in source
    assert "NextResponse.redirect" not in source
    assert "status: 30" not in source


def test_session_links_appends_the_token_to_the_built_link() -> None:
    """``buildSessionUrl`` stays the pure deep-link builder (host rewriting
    happens BEFORE the final URL); ``appendAuthToken`` adds the credential
    with URLSearchParams on that built link — standard Base64's ``+`` must
    not decode as a space — and the fetch wrapper posts only the configured
    url + password to the proxy route."""
    source = _SESSION_LINKS.read_text(encoding="utf-8")
    assert "export function buildSessionUrl(" in source
    assert "export function appendAuthToken(" in source
    assert 'url.searchParams.set("auth_token", authToken)' in source
    assert "export async function fetchSessionAuthToken(" in source
    assert '"/api/servers/session-token"' in source
    assert "JSON.stringify({ url: serverUrl, password })" in source
    # No password is ever stored or logged on the client side.
    assert "localStorage" not in source
    assert "console." not in source
    # The opening comment documents the exchange + fallback — the old
    # "always lands on the password panel" claim is gone.
    assert "auth_token" in source
    assert "/api/pair" in source
    assert "/auth/connect/" in source
    assert "never embeds credentials in the URL" not in source


def test_stage_sessions_intercept_only_plain_primary_clicks() -> None:
    """The anchor's href stays the PLAIN deep link; only an unmodified
    primary click is intercepted, the tab opens SYNCHRONOUSLY inside the
    user gesture (mobile popup blockers reject window.open after an await),
    and every failure path lands on the plain link + sign-in flow."""
    source = _STAGE_SESSIONS.read_text(encoding="utf-8")
    # The plain link remains the native behavior (href untouched) ...
    assert "href={href}" in source
    assert 'target="_blank"' in source
    # ... intercepted for the tokenized open ...
    assert "onClick={(e) => void openSessionWithToken(e, href, server)}" in source
    # Unmodified primary clicks ONLY: modified clicks (new tab/window, copy
    # address) and middle clicks keep the native behavior.
    assert "e.button !== 0" in source
    assert "e.ctrlKey || e.metaKey || e.shiftKey || e.altKey" in source
    # The tab opens synchronously (inside the gesture), before any await.
    assert 'window.open("", "_blank")' in source
    # The exchange + the append happen on the BUILT link ...
    assert "fetchSessionAuthToken(server.url, server.password)" in source
    assert "appendAuthToken(href, authToken)" in source
    # ... and BOTH failure shapes (no token, unparseable tokenized URL) fall
    # back to the plain deep link.
    assert "const target = authToken ? (appendAuthToken(href, authToken) ?? href) : href;" in source
    # No stored password path: a click without one is left native.
    assert 'if (!server?.password) return;' in source
    # The secret never touches client storage.
    assert "localStorage" not in source
    assert "console." not in source
    # The tooltip no longer claims every open asks for the password, while
    # the Copy-password fallback stays documented.
    assert "It asks for the server password" not in source
    assert "use Copy password" in source