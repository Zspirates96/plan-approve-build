"""LIVE integration tests — issue #7: the session links open the OpenCode
web UI SIGNED IN, without pasting the server password.

What only a RUNNING system proves (the unit suite cannot see any of this):

- a click on a stage's session link opens a tab whose URL is the deep link
  ``/server/<key>/session/<id>`` PLUS a non-empty ``auth_token`` parameter —
  the dashboard proxy walked the OpenCode pairing API (``/api/pair`` ->
  ``/auth/connect/<code>``) and the credential rides the URL, never the raw
  server password;
- the ``auth_token`` value decodes (standard Base64) to ``opencode:<token>``
  with a NON-EMPTY token distinct from the configured password;
- every click mints a FRESH credential (two clicks -> two different tokens —
  the dashboard never caches/reuses one);
- the tokenized tab is OPENER-ISOLATED (``win.opener = null`` — the opened
  web UI can never script the dashboard page);
- a server WITHOUT the pairing API (``/_mock/pairing`` off -> ``/api/pair``
  404s) falls back to the PLAIN deep link (no ``auth_token``) — the sign-in
  panel + Copy-password path;
- a server WITHOUT a stored password keeps the NATIVE plain-link click (no
  exchange, no tokenized URL) — the component's nothing-to-trade guard;
- the session-token route DIRECTLY (logged in): the success shape (a
  standard-Base64 ``opencode:<token>`` credential + ``no-store``), a fresh
  credential per call, the 400/502 error envelope (bad body, non-http url,
  missing password, unreachable server), and the ``{ data: ... }`` envelope
  unwrapping (the shape the real OpenCode server uses on its session routes);
- the session row stays phone-safe: no horizontal page scroll at 360 px
  (the dashboard's AGENTS.md mobile rule — the click handoff must not alter
  the row's geometry);
- the mock's pairing contract itself: a pairing code is single-use (the
  second redeem of the same code is 401) and ``/api/pair`` without
  credentials is 401.

Boots per :mod:`tests.live.conftest` (Postgres 5433, mock OpenCode 4100,
Aegra 2097), THEN the dashboard from the checkout under test pointed at the
SAME stack::

    cd dashboard
    $env:AEGRA_URL="http://127.0.0.1:2097"; $env:DASHBOARD_PASSWORD="<pw>"
    npm run dev -- --port 3123

One-time browser install::

    uv run --with playwright playwright install chromium

Run with the live gate open::

    $env:PAB_LIVE="1"; $env:PAB_DASHBOARD_URL="http://localhost:3123";
    $env:PAB_DASHBOARD_PASSWORD="<pw>";
    uv run --with playwright pytest tests/live/test_dashboard_session_link_token.py -q

Use ``localhost`` (not 127.0.0.1) for the dashboard URL against ``next dev``
(the page's client runtime breaks on cross-origin dev resources). Without
playwright installed, without ``PAB_DASHBOARD_PASSWORD``, or without a
reachable dashboard every test here FAILS loudly — a missing dashboard setup
is a setup ERROR, never a silent skip (shared gate: ``dashboard_gate`` in
tests/live/conftest.py).
"""

from __future__ import annotations

import base64
import os
import re
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from tests.live.conftest import MOCK_URL, STACK_URL as STACK, dashboard_gate

DASHBOARD_URL = os.environ.get("PAB_DASHBOARD_URL", "http://localhost:3123")
DASHBOARD_PASSWORD = os.environ.get("PAB_DASHBOARD_PASSWORD", "")

TITLE = "IT session link token"
SERVER_PASSWORD = "it-link-pw-7f3a"
SESSION_ID = "ses-link-it-1"

# The second thread's seed: same shape, but its role server carries NO
# password — the nothing-to-trade native-navigation path.
NO_PW_TITLE = "IT session link token — no password"
NO_PW_SESSION_ID = "ses-link-it-nopw"

# The deep link shapes the thread page builds for the seeded stage (the mock
# URL is the configured server url; the dashboard page hostname is loopback,
# so the loopback rewrites leave it as-is). The TOKENIZED one carries the
# ``auth_token`` parameter; the PLAIN one must NOT (the fallback).
TOKENIZED_LINK_RE = re.compile(
    r"/server/[^/]+/session/" + SESSION_ID + r"\?auth_token="
)
PLAIN_LINK_RE = re.compile(r"/server/[^/]+/session/" + SESSION_ID + r"$")
NO_PW_LINK_RE = re.compile(r"/server/[^/]+/session/" + NO_PW_SESSION_ID + r"$")


def _put(client: httpx.Client, namespace: list[str], key: str, value: object) -> None:
    r = client.put(
        f"{STACK}/store/items",
        json={"namespace": namespace, "key": key, "value": value},
    )
    assert r.status_code < 300, f"store put {namespace}/{key} failed: {r.status_code} {r.text}"


def _delete(client: httpx.Client, namespace: list[str], key: str) -> None:
    try:
        client.request(
            "DELETE",
            f"{STACK}/store/items",
            json={"namespace": namespace, "key": key},
        )
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass


def _wait_popup_url(popup, pattern: re.Pattern) -> str:
    """Wait for the popup's navigation to the matching URL. Event-driven on
    purpose: the sync API's raw ``time.sleep`` blocks Playwright's event
    dispatch, so a poll-and-read-``popup.url`` loop watches a STALE url and
    misses the navigation entirely — ``wait_for_url``'s predicate does the
    watching from inside the event loop. ``commit`` is enough (the mock
    answers the deep link with a 404 JSON — the URL is the assertion)."""
    popup.wait_for_url(
        lambda url: bool(pattern.search(url)),
        timeout=30_000,
        wait_until="commit",
    )
    return popup.url


def _decode_auth_token(value: str) -> str:
    """The credential behind an ``auth_token`` parameter: standard Base64 of
    ``opencode:<token>`` (validate=True — a naive concatenation that let a
    bare ``+`` through would decode to a space and fail here loudly)."""
    decoded = base64.b64decode(value, validate=True).decode("utf-8")
    assert decoded.startswith("opencode:"), f"not the Basic shape: {decoded!r}"
    return decoded[len("opencode:") :]


def _popup_token(popup_url: str) -> str:
    parsed = urlsplit(popup_url)
    values = parse_qs(parsed.query).get("auth_token", [])
    assert len(values) == 1, f"exactly one auth_token expected: {popup_url}"
    return _decode_auth_token(values[0])


@pytest.fixture(scope="module")
def seeded(_client: httpx.Client) -> dict:
    """One terminal thread pinned to a single plan stage, with the live
    session-tracking item and the role server (Basic-auth password) the link
    row needs. Teardown removes everything it created."""
    r = _client.post(
        f"{STACK}/threads",
        json={"metadata": {"graph": "pipeline", "graph_id": "pipeline"}},
    )
    assert r.status_code < 300, f"thread create failed: {r.status_code} {r.text}"
    tid = r.json()["thread_id"]
    try:
        s = _client.post(
            f"{STACK}/threads/{tid}/state",
            json={
                "values": {
                    "title": TITLE,
                    "issue": f"{TITLE} — seeded for the session-link suite.",
                    "repo": "demo",
                    "plan": "",
                    "gate": None,
                    "feedback": None,
                    "round": 1,
                    # Terminal: no run poller, the panels render the seeded
                    # config deterministically.
                    "status": "done",
                    "timeline": [],
                }
            },
        )
        assert s.status_code < 300, f"state write failed: {s.status_code} {s.text}"

        _put(
            _client,
            ["pipeline", "pins"],
            tid,
            {
                "name": "it-session-link-token",
                "config": {
                    "name": "it-session-link-token",
                    "stages": [{"id": "plan", "kind": "plan"}],
                },
            },
        )
        # The tracking item the link row reads (stage key -> session).
        _put(
            _client,
            ["pipeline", "sessions", tid],
            "plan",
            {"session": SESSION_ID, "role": "dev"},
        )
        # The role server: the mock URL + a password (the exchange's only
        # input — distinct from anything the URL may carry).
        _put(
            _client,
            ["pipeline", "servers"],
            "dev",
            {"url": MOCK_URL, "workspace": "/repo", "password": SERVER_PASSWORD},
        )
        yield {"thread_id": tid}
    finally:
        _delete(_client, ["pipeline", "sessions", tid], "plan")
        _delete(_client, ["pipeline", "pins"], tid)
        _delete(_client, ["pipeline", "servers"], "dev")
        try:
            _client.delete(f"{STACK}/threads/{tid}")
        except Exception:  # noqa: BLE001
            pass


@pytest.fixture(scope="module")
def seeded_no_password(_client: httpx.Client) -> dict:
    """A second thread whose stage session role points at a server WITHOUT a
    password: the exchange has nothing to trade, so the click must keep the
    NATIVE plain-link behavior. Teardown removes everything it created."""
    r = _client.post(
        f"{STACK}/threads",
        json={"metadata": {"graph": "pipeline", "graph_id": "pipeline"}},
    )
    assert r.status_code < 300, f"thread create failed: {r.status_code} {r.text}"
    tid = r.json()["thread_id"]
    try:
        s = _client.post(
            f"{STACK}/threads/{tid}/state",
            json={
                "values": {
                    "title": NO_PW_TITLE,
                    "issue": f"{NO_PW_TITLE} — seeded for the session-link suite.",
                    "repo": "demo",
                    "plan": "",
                    "gate": None,
                    "feedback": None,
                    "round": 1,
                    "status": "done",
                    "timeline": [],
                }
            },
        )
        assert s.status_code < 300, f"state write failed: {s.status_code} {s.text}"
        _put(
            _client,
            ["pipeline", "pins"],
            tid,
            {
                "name": "it-session-link-token-nopw",
                "config": {
                    "name": "it-session-link-token-nopw",
                    "stages": [{"id": "plan", "kind": "plan"}],
                },
            },
        )
        _put(
            _client,
            ["pipeline", "sessions", tid],
            "plan",
            {"session": NO_PW_SESSION_ID, "role": "test"},
        )
        # The role server: the mock URL, NO password (the nothing-to-trade
        # shape — the component's guard leaves the click native).
        _put(
            _client,
            ["pipeline", "servers"],
            "test",
            {"url": MOCK_URL, "workspace": "/repo", "password": None},
        )
        yield {"thread_id": tid}
    finally:
        _delete(_client, ["pipeline", "sessions", tid], "plan")
        _delete(_client, ["pipeline", "pins"], tid)
        _delete(_client, ["pipeline", "servers"], "test")
        try:
            _client.delete(f"{STACK}/threads/{tid}")
        except Exception:  # noqa: BLE001
            pass


@pytest.fixture(scope="module")
def api(_client: httpx.Client) -> httpx.Client:
    """A client logged into the dashboard (its proxy gates every route except
    the login surface) for the session-token route's DIRECT probes. FAILS
    (never skips) when the dashboard setup is missing — the shared gate."""
    dashboard_gate(DASHBOARD_URL, DASHBOARD_PASSWORD)
    client = httpx.Client(timeout=60)
    r = client.post(
        f"{DASHBOARD_URL}/api/login", json={"password": DASHBOARD_PASSWORD}
    )
    assert r.status_code == 200, f"dashboard login failed: {r.status_code} {r.text[:200]}"
    try:
        yield client
    finally:
        client.close()


@pytest.fixture(scope="module")
def page(seeded):
    """One logged-in browser page for the module. The shared gate FAILS
    (never skips) when the dashboard setup is missing — see the conftest
    docstring, boot step 4."""
    pw = dashboard_gate(DASHBOARD_URL, DASHBOARD_PASSWORD)

    driver = pw.sync_playwright().start()
    browser = driver.chromium.launch(headless=True)
    ctx = browser.new_context(viewport={"width": 1280, "height": 800})
    page = ctx.new_page()
    page.set_default_timeout(15_000)
    # Log in through the real login form (the proxy gates every other route).
    page.goto(f"{DASHBOARD_URL}/login")
    page.fill("#password", DASHBOARD_PASSWORD)
    page.click('button[type=submit]')
    try:
        page.wait_for_url("**/issues", timeout=20_000)
    except Exception as exc:  # noqa: BLE001
        browser.close()
        driver.stop()
        pytest.fail(f"dashboard login failed at {DASHBOARD_URL}: {exc}")
    yield page
    ctx.close()
    browser.close()
    driver.stop()


def _open_thread_with_link_row(page, seeded, session_id: str = SESSION_ID):
    """Open the thread page and the plan panel; return the session link. The
    panel may already be open (auto-open effect) — accept either state."""
    page.goto(f"{DASHBOARD_URL}/issues/{seeded['thread_id']}")
    page.wait_for_selector("#panel-plan summary", timeout=30_000)
    try:
        page.wait_for_selector("#panel-plan[open]", timeout=4_000)
    except Exception:  # noqa: BLE001 - not open yet: open it
        page.click("#panel-plan > summary")
        page.wait_for_selector("#panel-plan[open]", timeout=5_000)
    link = page.locator(f"#panel-plan a[href*='{session_id}']")
    link.wait_for(state="visible", timeout=10_000)
    return link


def test_session_link_opens_signed_in_with_a_fresh_token(page, seeded):
    """THE issue: a plain primary click opens the session SIGNED IN — the tab
    lands on the deep link with a non-empty ``auth_token`` (a session
    credential, never the raw server password), and a second click mints a
    DIFFERENT token (no caching/reuse)."""
    link = _open_thread_with_link_row(page, seeded)
    # The anchor's href stays the PLAIN deep link (native fallback/copy-link
    # behavior) — the token is added to the opened URL, not the DOM href.
    href = link.get_attribute("href") or ""
    assert PLAIN_LINK_RE.search(href), href
    assert "auth_token" not in href

    with page.expect_popup() as popped:
        link.click()
    popup = popped.value
    token = _popup_token(_wait_popup_url(popup, TOKENIZED_LINK_RE))
    assert token, "the exchanged credential must be non-empty"
    assert token != SERVER_PASSWORD, "the raw server password must not ride the URL"
    assert SERVER_PASSWORD not in popup.url, popup.url
    # The tokenized tab is opener-isolated (``win.opener = null`` — the same
    # isolation the anchor's rel="noreferrer" gives the native path): the web
    # UI the link opens must never be able to script the dashboard page.
    # Probe the DOM itself, NOT Playwright's target bookkeeping: the popup
    # target is created WITH an openerId (window.open without the noopener
    # feature) and Chromium keeps reporting that target-level opener even
    # after the page's script nulls window.opener — page.opener() would
    # false-alarm on a correctly isolated tab.
    assert popup.evaluate("window.opener === null"), (
        "the opened tab must not keep an opener reference to the dashboard"
    )
    popup.close()

    # Fresh credential per click: the dashboard never caches/reuses one.
    with page.expect_popup() as popped:
        link.click()
    popup2 = popped.value
    token2 = _popup_token(_wait_popup_url(popup2, TOKENIZED_LINK_RE))
    assert token2 and token2 != token, (
        f"each click must mint a fresh session token: {token!r} vs {token2!r}"
    )
    popup2.close()


def test_session_link_falls_back_without_pairing_support(_client: httpx.Client, page, seeded):
    """A server WITHOUT the pairing API (``/api/pair`` 404s) falls back to
    the PLAIN deep link — the sign-in panel + Copy-password path — never a
    half-tokenized URL."""
    r = _client.post(f"{MOCK_URL}/_mock/pairing", json={"supported": False})
    assert r.status_code == 200, r.text
    try:
        link = _open_thread_with_link_row(page, seeded)
        with page.expect_popup() as popped:
            link.click()
        popup = popped.value
        url = _wait_popup_url(popup, PLAIN_LINK_RE)
        assert "auth_token" not in url, url
        popup.close()
    finally:
        r = _client.post(f"{MOCK_URL}/_mock/pairing", json={"supported": True})
        assert r.status_code == 200, r.text


def test_mock_pairing_is_single_use(_client: httpx.Client) -> None:
    """The mock's pairing contract the dashboard proxy relies on: a pairing
    code redeems EXACTLY once (second redeem -> 401, like the real server's
    "expired or already used"), and ``/api/pair`` without credentials is 401.
    No browser involved — the exchange shape itself."""
    basic = base64.b64encode(b"opencode:anything").decode()
    # No credentials -> 401 (the real server's shape).
    r = _client.post(f"{MOCK_URL}/api/pair")
    assert r.status_code == 401, r.text
    # Mint + redeem + single-use.
    r = _client.post(
        f"{MOCK_URL}/api/pair", headers={"authorization": f"Basic {basic}"}
    )
    assert r.status_code == 200, r.text
    code = r.json()["code"]
    assert code
    r = _client.get(
        f"{MOCK_URL}/auth/connect/{code}",
        headers={"accept": "application/json"},
    )
    assert r.status_code == 200, r.text
    assert r.json()["token"]
    r = _client.get(
        f"{MOCK_URL}/auth/connect/{code}",
        headers={"accept": "application/json"},
    )
    assert r.status_code == 401, f"the code must be single-use: {r.text}"


def test_session_link_without_a_password_opens_the_plain_link_natively(
    page, seeded_no_password
):
    """No stored password -> the exchange has NOTHING TO TRADE: the click
    keeps the native plain-link behavior (the component's
    ``if (!server?.password) return;`` guard) — no tokenized URL, no exchange
    call, the anchor's own ``target=_blank`` navigation."""
    link = _open_thread_with_link_row(page, seeded_no_password, NO_PW_SESSION_ID)
    with page.expect_popup() as popped:
        link.click()
    popup = popped.value
    url = _wait_popup_url(popup, NO_PW_LINK_RE)
    assert "auth_token" not in url, url
    popup.close()


def test_session_link_row_mobile_no_hscroll(page, seeded):
    """The session row IS the changed surface of issue #7 (the click
    handoff) — at 360 px the page must keep NO horizontal scroll (the
    dashboard's AGENTS.md mobile rule): the row keeps wrapping
    (flex-wrap) exactly as before the handoff."""
    page.set_viewport_size({"width": 360, "height": 844})
    try:
        _open_thread_with_link_row(page, seeded)
        scroll = page.evaluate(
            "() => ({w: document.documentElement.scrollWidth, "
            "c: document.documentElement.clientWidth})"
        )
        assert scroll["w"] <= scroll["c"] + 1, (
            f"horizontal page scroll at 360px with the session row: {scroll}"
        )
    finally:
        page.set_viewport_size({"width": 1280, "height": 800})


# --------------------------------------------------------------------------
# The session-token route DIRECTLY (API-level probes of the new proxy)
# --------------------------------------------------------------------------


def test_session_token_route_exchange_shape(api: httpx.Client) -> None:
    """The route's success contract over direct HTTP: a 200 carrying a
    standard-Base64 ``opencode:<token>`` credential (non-empty, never the
    raw password), ``cache-control: no-store``, and a FRESH credential per
    call — the route never caches one."""
    body = {"url": MOCK_URL, "password": SERVER_PASSWORD}
    r = api.post(f"{DASHBOARD_URL}/api/servers/session-token", json=body)
    assert r.status_code == 200, r.text
    assert r.headers.get("cache-control") == "no-store", dict(r.headers)
    token = _decode_auth_token(r.json()["authToken"])
    assert token, "the exchanged session token must be non-empty"
    assert token != SERVER_PASSWORD, "the raw password must not ride the credential"

    r2 = api.post(f"{DASHBOARD_URL}/api/servers/session-token", json=body)
    assert r2.status_code == 200, r2.text
    token2 = _decode_auth_token(r2.json()["authToken"])
    assert token2 and token2 != token, (
        f"each exchange must mint a fresh token: {token!r} vs {token2!r}"
    )


def test_session_token_route_rejects_bad_requests(api: httpx.Client) -> None:
    """The route's 400 envelope: an unparseable body, a non-http(s) url (no
    SSRF-ish scheme), and a missing/empty password (nothing to exchange —
    the client falls back to the plain link)."""
    url = f"{DASHBOARD_URL}/api/servers/session-token"
    r = api.post(
        url, content=b"{not json", headers={"content-type": "application/json"}
    )
    assert r.status_code == 400, f"invalid body must be 400: {r.status_code} {r.text}"
    r = api.post(url, json={"url": "ftp://example.invalid", "password": "x"})
    assert r.status_code == 400, f"non-http url must be 400: {r.status_code} {r.text}"
    r = api.post(url, json={"url": MOCK_URL, "password": ""})
    assert r.status_code == 400, f"empty password must be 400: {r.status_code} {r.text}"
    r = api.post(url, json={"url": MOCK_URL})
    assert r.status_code == 400, f"missing password must be 400: {r.status_code} {r.text}"


def test_session_token_route_unreachable_server(api: httpx.Client) -> None:
    """An unreachable OpenCode server answers 502 ``unreachable: ...`` (the
    fetch fails fast on connection refused) — never a hang, never a 200."""
    r = api.post(
        f"{DASHBOARD_URL}/api/servers/session-token",
        json={"url": "http://127.0.0.1:9", "password": SERVER_PASSWORD},
    )
    assert r.status_code == 502, f"unreachable server must be 502: {r.status_code} {r.text}"
    assert r.json().get("error", "").startswith("unreachable"), r.text


def test_session_token_route_unwraps_the_data_envelope(api: httpx.Client, _client: httpx.Client) -> None:
    """The real OpenCode server wraps its session-route answers in the
    ``{ data: ... }`` envelope (the dashboard's active-sessions proxy
    unwraps the very same shape); the session-token route must unwrap the
    pairing answers the same way. Script the mock to answer WRAPPED and
    prove the exchange still yields a valid credential."""
    r = _client.post(
        f"{MOCK_URL}/_mock/pairing", json={"supported": True, "envelope": True}
    )
    assert r.status_code == 200, r.text
    try:
        r = api.post(
            f"{DASHBOARD_URL}/api/servers/session-token",
            json={"url": MOCK_URL, "password": SERVER_PASSWORD},
        )
        assert r.status_code == 200, f"wrapped answers must unwrap: {r.status_code} {r.text}"
        token = _decode_auth_token(r.json()["authToken"])
        assert token and token != SERVER_PASSWORD
    finally:
        r = _client.post(f"{MOCK_URL}/_mock/pairing", json={"supported": True})
        assert r.status_code == 200, r.text