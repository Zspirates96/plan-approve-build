"""Live integration tests: the REAL stack over REAL HTTP.

What the unit suite (``tests/test_graph.py``) cannot see, these prove:
the pipeline graph running inside a real **Aegra server** (real
Postgres checkpointer, real interrupt/resume, real store-backed config
resolution, real OpenCode client code over the network) behaves per the
issue's requirements. Only the OpenCode server itself is faked — by
:mod:`tests.live.mock_opencode_server`, the unit suite's own
``MockOpenCode`` handler wrapped in real HTTP.

The dashboard modules are NOT skippable when the live gate is open: they
FAIL loudly unless the dashboard server is booted (step 5) — a missing
dashboard is a setup error, never a silent skip.

Boot the stack (from the repo root; see each command's note). The live
ports are deliberately NOT the deployment ports — 2026/2027/3000/5432/6379
belong to the dev stack; never point these tests at it:

1. PostgreSQL (isolated — never the dev stack's database)::

       docker run -d --name pab-it-postgres -e POSTGRES_USER=pab_it \
         -e POSTGRES_PASSWORD=pab_it -e POSTGRES_DB=pab_it \
         -p 5433:5432 pgvector/pgvector:pg18

2. An isolated Redis for the fast signal wake-up (broker jobs remain off)::

       docker run -d --name pab-it-redis -p 6381:6379 redis:7-alpine

3. The mock OpenCode server — ``--stack-url`` points it at the stack's store,
   where the MCP signal bus lives (agent stages report through it; WITHOUT
   it every agent stage waits for a report that never arrives — the fallback
   cap is the 2-hour ``DEFAULT_AGENT_TIMEOUT_SECS`` and the test just looks hung). ``--redis-url`` adds only
   the bus wake-up, so the recommended command is::

       uv run python tests/live/mock_opencode_server.py --port 4100 --stack-url http://127.0.0.1:2097 --redis-url redis://localhost:6381/0

4. The Aegra server from THIS checkout (fresh database)::

       $env:POSTGRES_USER="pab_it"; $env:POSTGRES_PASSWORD="pab_it";
       $env:POSTGRES_HOST="localhost"; $env:POSTGRES_PORT="5433";
       $env:POSTGRES_DB="pab_it"; $env:AUTH_TYPE="noop"; $env:PORT="2097";
       $env:REDIS_URL="redis://localhost:6381/0"; $env:REDIS_BROKER_ENABLED="false";
       # The backend FAILS LOUDLY at provisioning without BOTH (every
       # agent-stage test would escalate): opencode/mcp_config.py names the
       # missing one before any PUT. The mock-based stack never DIALS the
       # URL — the mock answers /api/mcp ``connected`` and the agents report
       # through the mock's signal bus — so any valid http(s) URL + any
       # non-empty secret work (a real stack uses the pipeline MCP service's
       # address + its shared bearer, see .env.example).
       $env:PAB_MCP_URL="http://pab-host:2027/mcp";
       $env:MCP_AUTH_TOKEN="test-stack-token"
       uv run aegra db upgrade
       uv run aegra serve --port 2097

5. The dashboard from THIS checkout, pointed at the step-4 stack (the
   browser/API modules need it — they FAIL, not skip, without it). First
   ``npm install`` in ``dashboard/`` if node_modules is missing::

       cd dashboard
       $env:AEGRA_URL="http://127.0.0.1:2097"; $env:DASHBOARD_PASSWORD="<pw>"
       npm run build
       $env:PORT="3123"; node .next/standalone/server.js

   If the standalone server's asset layout is incomplete on a machine, the
   development fallback is ``npm run dev -- --port 3123``. Either way, wait
   for ``http://localhost:3123/login`` to answer 200 before running pytest.
   The production build is preferred: Next dev compiles each route on its
   first hit.

6. OPTIONAL — the kill-capable stack for the platform-kill watchdog test
   (``test_watchdog_platform_kill``): its OWN database (the store's seeds must
   not collide with the main stack's), a LOW job-timeout cap, and a HANG-MODE
   mock (the signal bus OFF — agent stages wait for reports that never arrive,
   so runs hang mid-node until the platform kills them). Without it that module
   SKIPS:

   a. Its database (same Postgres container):
        docker exec pab-it-postgres psql -U pab_it -c "CREATE DATABASE pab_it_kill"
   b. The hang-mode mock (NO --stack-url):
        uv run python tests/live/mock_opencode_server.py --port 4101
   c. A Redis for the kill stack's broker — the job-timeout kill lives in the
      REDIS worker executor (the local asyncio executor has no cap; without
      the broker a "kill stack" never kills):
        docker run -d --name pab-it-redis-kill -p 6380:6379 redis:7-alpine
   d. The kill-capable Aegra (step 4's recipe + the broker + the low cap +
      the new DB):
        $env:POSTGRES_USER="pab_it"; $env:POSTGRES_PASSWORD="pab_it";
        $env:POSTGRES_HOST="localhost"; $env:POSTGRES_PORT="5433";
        $env:POSTGRES_DB="pab_it_kill"; $env:AUTH_TYPE="noop"; $env:PORT="2098";
        $env:REDIS_BROKER_ENABLED="true"; $env:REDIS_URL="redis://localhost:6380/0";
        $env:BG_JOB_TIMEOUT_SECS="20";
        uv run aegra db upgrade
        uv run aegra serve --port 2098

   Then export the module gate:
       $env:PAB_LIVE_KILL_STACK_URL="http://127.0.0.1:2098";
       $env:PAB_LIVE_KILL_MOCK_URL="http://127.0.0.1:4101";

   Keep the cap >= ~10s (the recipe's 20 is comfortable): the test measures
   the kill's SHAPE, not the exact cap, and both kill cycles must fit the
   5-minute-per-test budget.

Then run the suite with the gate open::

    $env:PAB_LIVE="1";
    $env:PAB_DASHBOARD_URL="http://localhost:3123";
    $env:PAB_DASHBOARD_PASSWORD="<pw>";
    uv run --extra live pytest tests/live -q

Use this faster iteration command when the fixed-window and watchdog coverage
is not needed::

    uv run --extra live pytest tests/live -m "not slow_window and not watchdog" -q

Without ``PAB_LIVE=1`` every test here SKIPS — the unit suite stays
server-free by design. Shared-stack tests additionally require both endpoints
to be healthy; ``local`` probes need the environment switch but not the shared
stack. With the gate open every test must
complete within 5 minutes or the run fails (pytest-timeout): on POSIX the
test fails and the run continues; Windows has no SIGALRM, so the thread
method dumps every thread stack and TERMINATES THE PROCESS — a hang aborts
the run loudly instead of freezing it. The endpoints are configurable:
``PAB_LIVE_STACK_URL`` (default http://127.0.0.1:2097),
``PAB_LIVE_MOCK_URL`` (default http://127.0.0.1:4100),
``PAB_DASHBOARD_URL`` (default http://localhost:3123),
``PAB_DASHBOARD_PASSWORD`` (no default — the dashboard modules fail
without it).
"""

from __future__ import annotations

import asyncio
import contextlib
import os

import httpx
import pytest

STACK_URL = os.environ.get("PAB_LIVE_STACK_URL", "http://127.0.0.1:2097")
MOCK_URL = os.environ.get("PAB_LIVE_MOCK_URL", "http://127.0.0.1:4100")

LIVE_DIR = os.path.dirname(os.path.abspath(__file__))
SKIP_REASON = (
    "PAB_LIVE=1 and a booted live stack required "
    f"(stack {STACK_URL}, mock {MOCK_URL} — see tests/live/conftest.py)"
)


def _up(url: str) -> bool:
    try:
        return httpx.get(f"{url}/health", timeout=2).status_code == 200
    except Exception:  # noqa: BLE001 - any failure == not up
        return False


def _gate_open() -> bool:
    return os.environ.get("PAB_LIVE") == "1" and _up(STACK_URL) and _up(MOCK_URL)


# Every live test must complete within 5 minutes or the run fails
# (pytest-timeout — see the module docstring for the Windows
# process-termination behavior).
LIVE_TEST_TIMEOUT_SECS = 300


def run_async(coro):
    """Run a live-suite coroutine to completion from synchronous test code.

    ``asyncio.run`` raises when the CALLING thread already has a running
    event loop — and the shared session browser's Playwright sync API keeps
    one running on the main thread for as long as the driver is alive (its
    greenlet bridge marks the dispatcher's loop running — see
    ``playwright/_impl/_greenlets.py``'s ``wait_for_future``). The session
    driver outlives every module, so ANY module after the first browser
    module must not assume a bare ``asyncio.run`` works.

    When a loop is already running the coroutine goes to a fresh loop on a
    worker thread instead; every coroutine the live suite runs is
    network-bound (httpx / QueueWorker / MCP protocol), so both call shapes
    behave identically. The same pattern the guarded ``_tick``/``_run``
    helpers in the browser modules use — centralized here so the new modules
    don't have to rediscover it.
    """
    if asyncio.events._get_running_loop() is not None:
        import concurrent.futures

        def _fresh_loop():
            loop = asyncio.new_event_loop()
            try:
                return loop.run_until_complete(coro)
            finally:
                loop.close()

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            return pool.submit(_fresh_loop).result()
    return asyncio.run(coro)


def pytest_collection_modifyitems(config, items):
    """Apply the live opt-in gate, classification markers, and timeout cap.

    ``local`` probes need only ``PAB_LIVE=1``; every other live test is
    classified as shared-stack and additionally requires both endpoints to be
    healthy. This keeps standalone git/Docker/tooling probes from being hidden
    by an unrelated shared-stack outage.
    """
    gate_open = _gate_open()
    live_enabled = os.environ.get("PAB_LIVE") == "1"
    timeout = pytest.mark.timeout(LIVE_TEST_TIMEOUT_SECS)
    stack_skip = pytest.mark.skip(reason=SKIP_REASON)
    local_skip = pytest.mark.skip(
        reason="PAB_LIVE=1 required for standalone live probes "
        "(see tests/live/conftest.py)"
    )
    for item in items:
        if str(item.path.parent) != LIVE_DIR:
            continue
        item.add_marker(timeout)
        if item.get_closest_marker("local") is not None:
            if not live_enabled:
                item.add_marker(local_skip)
            continue
        item.add_marker(pytest.mark.stack)
        if not gate_open:
            item.add_marker(stack_skip)


def _playwright_module():
    """Import Playwright only for browser-backed live tests."""
    try:
        import playwright.sync_api as pw
    except ImportError:
        pytest.fail(
            "playwright is required for browser-backed dashboard live tests — "
            "run with the live extra (`uv run --extra live pytest tests/live`) "
            "and install Chromium (`uv run --extra live playwright install "
            "chromium`); see tests/live/conftest.py",
            pytrace=False,
        )
    return pw


def dashboard_gate(url: str, password: str, *, browser: bool = True):
    """Validate dashboard reachability and password; optionally require Playwright.

    API-only modules pass ``browser=False`` so they never import Playwright.
    Browser-backed modules keep the default and receive its sync API module.
    """
    try:
        reachable = httpx.get(f"{url}/login", timeout=5).status_code == 200
    except Exception:  # noqa: BLE001 — any failure == not up
        reachable = False
    if not reachable:
        pytest.fail(
            f"dashboard not reachable at {url} — boot it per step 5 of "
            "tests/live/conftest.py (AEGRA_URL at the live stack, port 3123) "
            "and wait for /login to answer before re-running",
            pytrace=False,
        )
    if not password:
        pytest.fail(
            "PAB_DASHBOARD_PASSWORD not set — export it (matching the "
            "dashboard's DASHBOARD_PASSWORD) per step 5 of "
            "tests/live/conftest.py",
            pytrace=False,
        )
    return _playwright_module() if browser else None


class _DashboardPageSession:
    """One session browser with an isolated context per module fixture.

    The context (and therefore its cookies, localStorage and sessionStorage)
    remains module-local. Safe static routes are warmed once so a Next dev
    fallback does not charge their first compile to a shortened real-time test.
    """

    def __init__(self, browser):
        self._browser = browser
        self._warmed = False

    @contextlib.contextmanager
    def open_page(
        self,
        url: str,
        password: str,
        *,
        viewport: tuple[int, int] = (1280, 800),
        default_timeout: int = 15_000,
        configure_context=None,
    ):
        dashboard_gate(url, password, browser=False)
        context = self._browser.new_context(
            viewport={"width": viewport[0], "height": viewport[1]}
        )
        try:
            if configure_context is not None:
                configure_context(context)
            page = context.new_page()
            page.set_default_timeout(default_timeout)
            page.goto(f"{url}/login")
            page.fill("#password", password)
            page.click('button[type=submit]')
            try:
                page.wait_for_url("**/issues", timeout=20_000)
            except Exception as exc:  # noqa: BLE001
                pytest.fail(f"dashboard login failed at {url}: {exc}")

            if not self._warmed:
                for path in ("/issues/new", "/pipeline", "/settings"):
                    page.goto(f"{url}{path}")
                    page.wait_for_load_state("domcontentloaded", timeout=20_000)
                self._warmed = True
                page.goto(f"{url}/issues")
                page.wait_for_load_state("domcontentloaded", timeout=20_000)
            yield page
        finally:
            context.close()


@pytest.fixture(scope="session")
def _dashboard_browser():
    pw = _playwright_module()
    driver = pw.sync_playwright().start()
    try:
        browser = driver.chromium.launch(headless=True)
    except BaseException:
        driver.stop()
        raise
    try:
        yield browser
    finally:
        browser.close()
        driver.stop()


@pytest.fixture(scope="session")
def dashboard_pages(_dashboard_browser):
    """Factory for isolated, logged-in dashboard pages."""
    return _DashboardPageSession(_dashboard_browser)


# The mock workspace: the same fake paths the unit suite uses, so the
# client's repo/worktree path building runs against familiar shapes.
WORKSPACE = "/repo"
REPO = "demo"

# The agent-stage signal-wait cap seeded into ``pipeline/meta`` (the stack
# fixture): with the bus wired (the mock server's --stack-url) a signal lands
# within the poll cadence, so a minute is pure headroom — and any future
# bus-wiring gap escalates in ~60s instead of hanging to the 2h default
# (DEFAULT_AGENT_TIMEOUT_SECS) with a busy thread nobody can explain.
LIVE_DEFAULT_TIMEOUT_SECS = 60


class Stack:
    """HTTP helpers over the Aegra API (Agent Protocol) + the mock server.

    ``stack_url`` / ``mock_url`` default to the module's main-stack endpoints;
    the platform-kill watchdog test passes its kill-capable stack's OWN
    endpoints (a separate database — the store's seeds must not collide)."""

    def __init__(
        self,
        client: httpx.Client,
        stack_url: str | None = None,
        mock_url: str | None = None,
    ):
        self.client = client
        self.stack_url = stack_url or STACK_URL
        self.mock_url = mock_url or MOCK_URL

    # -- store (configs, pins, servers) --------------------------------------

    def store_put(self, namespace: list[str], key: str, value) -> None:
        r = self.client.put(
            f"{self.stack_url}/store/items",
            json={"namespace": namespace, "key": key, "value": value},
        )
        assert r.status_code < 300, f"store put failed: {r.status_code} {r.text}"

    def store_search(self, namespace: list[str]) -> list[dict]:
        r = self.client.post(
            f"{self.stack_url}/store/items/search",
            json={"namespace_prefix": namespace, "limit": 200},
        )
        assert r.status_code < 300, f"store search failed: {r.status_code} {r.text}"
        return r.json().get("items", [])

    # -- mock server controls --------------------------------------------------

    def mock_reset(self) -> dict:
        r = self.client.post(f"{self.mock_url}/_mock/reset")
        assert r.status_code == 200, r.text
        return {}

    def mock_script(self, rules: list[dict]) -> None:
        r = self.client.post(f"{self.mock_url}/_mock/script", json={"rules": rules})
        assert r.status_code == 200, r.text

    def mock_shell_script(self, rules: list[dict]) -> None:
        """Script the SHELL replies (the verify/deploy stages' commands):
        ``{"command_contains": str, "exit": int, "output": str}`` — first
        match wins, no match falls through to the mock's default git
        plumbing. Empty rules clear the scripting."""
        r = self.client.post(f"{self.mock_url}/_mock/shell", json={"rules": rules})
        assert r.status_code == 200, r.text

    def mock_state(self) -> dict:
        r = self.client.get(f"{self.mock_url}/_mock/state")
        assert r.status_code == 200, r.text
        return r.json()

    def mock_fail(self, *, prompts: int = 0, shells: int = 0) -> None:
        """Arm the hard-failure scripting: the next N agent prompts (or N
        session-shell commands) die like a crashed OpenCode server (the
        failed prompt/command is NOT recorded) — the stage_error escalation
        tests. ``/_mock/reset`` (the per-test fixture) zeroes both."""
        r = self.client.post(
            f"{self.mock_url}/_mock/fail", json={"prompts": prompts, "shells": shells}
        )
        assert r.status_code == 200, r.text

    def mock_bus(self, **commands) -> None:
        """Script the commands the mocked implement/pr agents REPORT with
        their submit tools (the shell stages have no configured command any
        more): ``mock_bus(verify_command="make ci")`` and/or
        ``mock_bus(deploy_command="make deploy")``. The values replace the
        bus defaults until ``/_mock/reset`` restores them; ``None`` clears
        one (the shell stage then escalates loudly — no default it can run)."""
        r = self.client.post(f"{self.mock_url}/_mock/bus", json=commands)
        assert r.status_code == 200, r.text

    # -- threads / runs ----------------------------------------------------------

    def create_thread(self, thread_id: str | None = None) -> str:
        """Create a pipeline thread. ``thread_id`` opts into an explicit
        (numeric) id — the server echoes it back; omit it for a UUID."""
        payload: dict = {"metadata": {"graph": "pipeline"}}
        if thread_id is not None:
            payload["thread_id"] = thread_id
        r = self.client.post(f"{self.stack_url}/threads", json=payload)
        assert r.status_code < 300, f"thread create failed: {r.status_code} {r.text}"
        return r.json()["thread_id"]

    def put_config(self, name: str, stages: list[dict]) -> dict:
        """Seed a pipeline config in the store; returns the config dict."""
        config = {"name": name, "stages": stages}
        self.store_put(["pipeline", "configs"], name, config)
        return config

    def start(
        self,
        thread_id: str,
        issue: str,
        *,
        title: str | None = None,
        repo: str = REPO,
        config_name: str | None = None,
        config: dict | None = None,
        extra_input: dict | None = None,
    ) -> None:
        """Pin a config (if given) and run the thread until its first
        interrupt (the Agent Protocol's runs/wait blocks until then).
        ``extra_input`` seeds additional initial-state values — e.g. the
        command hints the agents report (``verify_command_hint`` /
        ``deploy_command_hint``): a graph without the reporting stage never
        gets them from a run."""
        if config_name is not None:
            assert config is not None, "config snapshot required for pinning"
            self.store_put(["pipeline", "pins"], thread_id, {"name": config_name, "config": config})
        payload = {
            "assistant_id": "pipeline",
            "input": {
                "title": title or "",
                "issue": issue,
                "repo": repo,
                "plan": "",
                "gate": None,
                "feedback": None,
                "round": 0,
                "status": "planning",
                **(extra_input or {}),
            },
        }
        self._runs_wait(thread_id, payload)

    def resume(self, thread_id: str, decision: dict) -> None:
        """Resume an interrupted run with a gate/escalation decision."""
        self._runs_wait(
            thread_id,
            {"assistant_id": "pipeline", "command": {"resume": decision}},
        )

    def _runs_wait(self, thread_id: str, payload: dict) -> None:
        r = self.client.post(
            f"{self.stack_url}/threads/{thread_id}/runs/wait",
            json=payload,
            timeout=120,
        )
        assert r.status_code < 300, f"run failed: {r.status_code} {r.text[:500]}"

    def state(self, thread_id: str) -> dict:
        r = self.client.get(f"{self.stack_url}/threads/{thread_id}/state")
        assert r.status_code < 300, f"state read failed: {r.status_code} {r.text[:300]}"
        return r.json()

    def values(self, thread_id: str) -> dict:
        return self.state(thread_id).get("values", {})

    def interrupt_kind(self, thread_id: str) -> str | None:
        interrupts = self.state(thread_id).get("interrupts") or []
        if not interrupts:
            return None
        return (interrupts[0].get("value") or {}).get("kind")


@pytest.fixture(scope="session")
def _client():
    with httpx.Client(timeout=60) as client:
        yield client


@pytest.fixture(scope="session")
def _stack_invariants(_client):
    """Session-wide live-stack invariants.

    The server registry and agent-timeout cap are infrastructure for every
    module, not per-test state. Seed them once; modules that temporarily
    replace an entry restore it rather than deleting the shared invariant.
    """
    s = Stack(_client)
    for role in ("dev", "test", "production"):
        s.store_put(
            ["pipeline", "servers"],
            role,
            {"url": MOCK_URL, "workspace": WORKSPACE, "password": None},
        )
    s.store_put(
        ["pipeline", "meta"], "agent_timeout", {"seconds": LIVE_DEFAULT_TIMEOUT_SECS}
    )
    yield s


@pytest.fixture
def stack(_client, _stack_invariants):
    """Reset only mutable mock scripting per test; the shared server and
    timeout invariants are seeded once by ``_stack_invariants``."""
    _client.post(f"{MOCK_URL}/_mock/reset")
    yield Stack(_client)
