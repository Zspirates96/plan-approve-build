"""Live probe of runtime MCP injection against a REAL OpenCode server.

The unit suite intercepts ``PUT /api/experimental/mcp/{server}`` at the
transport level, so it can prove the request shape but cannot prove that the
installed OpenCode release accepts that shape and exposes the resulting
tools. This module boots the real ``opencode serve`` binary and the real
pipeline MCP server, injects through the production client/config code, and
checks the observable registry status.

WHAT "connected" PROVES HERE (and why the injector carries the literal
bearer): against a real ``opencode serve`` v2.6.x, the runtime MCP registry
does NOT resolve host-side ``{env:…}`` placeholders — every placeholder
syntax (``{env:VAR}``, ``${env:VAR}``, ``${VAR}``, ``$env:VAR``) rides
through raw and the entry lands at ``needs_auth`` (HTTP 401 from the MCP
host), while a literal header connects; the config-patch route
(``experimental.config.update``) does not accept ``mcp`` fields at all. The
production injector therefore carries the stack bearer resolved from the
backend's OWN environment (``MCP_AUTH_TOKEN`` — exactly what this fixture
passes), and a connected status proves the full chain: the authenticated
runtime PUT, the entry's registration, and a completed AUTHENTICATED MCP
handshake against the real pipeline app with that bearer. The token's
exposure stays narrow by construction: it lands only in the OpenCode
server's IN-MEMORY runtime registry (no config file on disk — verified;
entries live "until restart", and the next issue re-injects with the
current token, so rotation self-heals), and it never appears in pap
source, git, the store, the dashboard, or prompts.

WHAT "connected" MEANS IS LOCATION-SCOPED: the runtime MCP registry is
per-LOCATION (directory), and agent sessions resolve MCP against the
worktree location they run in — never the server's default (its process
cwd). Every op below is therefore scoped to the fixture's ``worktree``
location (a directory DIFFERENT from the server's cwd, like production's
per-issue worktrees), and the scoping pin at the bottom asserts the
DEFAULT location never receives the entries: the structural blind spot
of the pre-fix live tests was reading status at the very location they
injected, so an injection landing in the server's default location —
invisible to every session — still "passed".

It lives under ``tests/live`` and is marked ``local``: ``PAB_LIVE=1`` is the
only suite gate, so the unit suite skips it and the shared Aegra stack is not
required. This module needs only the locally installed OpenCode and CodeGraph
binaries. It reuses one OpenCode process per module, but creates a fresh
worktree location and pipeline MCP app per test and removes the location's
runtime entries during teardown.

The Playwright case (``test_runtime_injection_connects_playwright``) is
ADDITIVE and OPTIONAL: it boots an ephemeral REAL ``@playwright/mcp`` process
(same headless / wildcard-host intent as production's ``playwright_mcp``
compose service, bound to a loopback test port) and proves the production
injector's remote ``playwright`` entry completes a real MCP handshake and stays
location-scoped. It needs ``npx`` to fetch the package on the fly; when npx (or
the package/browser) is unavailable that one case SKIPS — the
Pipeline/CodeGraph coverage is unaffected.
"""

from __future__ import annotations

import os
import secrets
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

import httpx
import pytest
import uvicorn

from plan_approve_build.mcp_server import StoreClient, build_app
from plan_approve_build.opencode.client import OpenCodeClient
from plan_approve_build.opencode.mcp_config import (
    McpBusUnavailable,
    ensure_mcp_servers,
    pipeline_config,
)

OPENCODE = shutil.which("opencode")
CODEGRAPH = shutil.which("codegraph")
# The Playwright live probe fetches @playwright/mcp on the fly through npx —
# OPTIONAL: when npx (or the package/browser) is unavailable the Playwright
# case alone skips; the Pipeline/CodeGraph coverage stands on its own.
NPX = shutil.which("npx")

pytestmark = [
    pytest.mark.local,
    pytest.mark.skipif(OPENCODE is None, reason="opencode binary not available"),
    pytest.mark.skipif(CODEGRAPH is None, reason="codegraph binary not available"),
]


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_until(ready, *, timeout: float, description: str) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if ready():
            return
        time.sleep(0.1)
    pytest.fail(f"timed out waiting for {description}", pytrace=False)


def _http_probe(url: str) -> int | None:
    """One readiness poll; connection errors mean "not up YET".

    A listener can still be starting when the first poll lands. Let the
    caller's deadline own the failure instead of escaping through ``ready()``
    on the first refused/timed-out connection.
    """
    try:
        return httpx.get(url, timeout=1).status_code
    except httpx.HTTPError:
        return None


def _stop(proc: subprocess.Popen[str]) -> None:
    """Terminate an OpenCode server AND its MCP children.

    ``terminate()/kill()`` only reach the direct child on Windows; the local
    ``codegraph serve`` process can otherwise outlive the server and keep its
    ephemeral database open. Close the captured pipe first, then kill the whole
    process tree where the platform provides a way to do so.
    """
    if proc.stdout is not None:
        proc.stdout.close()
    if proc.poll() is not None:
        return
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
            capture_output=True,
            timeout=10,
            check=False,
        )
    else:
        proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        if os.name == "nt":
            subprocess.run(
                ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                capture_output=True,
                timeout=10,
                check=False,
            )
        else:
            proc.kill()
        proc.wait(timeout=5)


def _assert_no_token_on_disk(root: Path, token: str) -> None:
    """The runtime injection must not persist its literal bearer.

    Scan every file beneath the isolated OpenCode root (config, data, state,
    logs, and any SQLite database) in chunks. The assertion never includes the
    token in its failure message.
    """
    needle = token.encode("utf-8")
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        with path.open("rb") as handle:
            previous = b""
            while chunk := handle.read(1024 * 1024):
                window = previous + chunk
                if needle in window:
                    pytest.fail(
                        "the literal pipeline bearer was persisted beneath the "
                        f"ephemeral OpenCode root: {path}",
                        pytrace=False,
                    )
                previous = window[-(len(needle) - 1):] if len(needle) > 1 else b""


def _status_by_name(client: OpenCodeClient, *, location: str) -> dict[str, dict]:
    """The MCP registry FOR ``location`` — name -> status. ``location`` is
    the worktree directory the sessions resolve (mandatory, like every MCP
    op; an unscoped read says nothing about the sessions)."""
    listing = client.list_mcp_servers(location=location)
    if not isinstance(listing, list):
        pytest.fail(f"GET /api/mcp returned an unexpected listing: {listing!r}")
    result: dict[str, dict] = {}
    for entry in listing:
        if isinstance(entry, dict) and entry.get("name"):
            result[str(entry["name"])] = entry.get("status") or {}
    return result


def _unscoped_names(base_url: str, password: str) -> list:
    """The server's DEFAULT (unscoped) registry — a raw httpx read, because
    the CLIENT refuses to make one (``location`` is mandatory: the unscoped
    call IS the bug — it reads/writes the server's default location, where
    no session resolves). The pre-fix live tests never read this: they
    checked status at the very location they injected, so an entry landing
    in the server's default location — invisible to every session — still
    "passed". The scoping pin asserts this listing stays free of the
    injected entries."""
    resp = httpx.get(
        f"{base_url}/api/mcp", auth=("opencode", password), timeout=10
    )
    resp.raise_for_status()
    payload = resp.json()
    data = payload.get("data") if isinstance(payload, dict) else payload
    if not isinstance(data, list):
        pytest.fail(f"unscoped GET /api/mcp returned an unexpected listing: {payload!r}")
    return [
        entry.get("name") for entry in data if isinstance(entry, dict)
    ]


def _wait_for_statuses(
    client: OpenCodeClient,
    expected: dict[str, str],
    *,
    location: str,
    timeout: float = 30.0,
) -> dict[str, dict]:
    """Poll ``location``'s registry until every expected name reports the
    expected status (the gate/monitor's verdict, scoped the same way)."""
    deadline = time.monotonic() + timeout
    statuses: dict[str, dict] = {}
    while time.monotonic() < deadline:
        statuses = _status_by_name(client, location=location)
        if all(
            statuses.get(name, {}).get("status") == status
            for name, status in expected.items()
        ):
            return statuses
        time.sleep(0.1)
    pytest.fail(
        "runtime MCP statuses did not converge: "
        f"expected={expected!r} actual={statuses!r}",
        pytrace=False,
    )


def _start_mcp(token: str, port: int | None = None) -> tuple[str, uvicorn.Server, threading.Thread]:
    """Start one real pipeline MCP app — on ``port`` when given (the
    incident-shape test revives the bus on the SAME address the injected
    entry carries), on a free port otherwise."""
    if port is None:
        port = _free_port()
    # The handshake does not read the store; the unreachable Aegra URL makes
    # accidental tool calls fail loudly instead of touching a real stack.
    app = build_app(StoreClient("http://127.0.0.1:1"), token)
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{port}/mcp"
    _wait_until(
        lambda: _http_probe(f"{url.rsplit('/', 1)[0]}/health") == 200,
        timeout=20,
        description="pipeline MCP health route",
    )
    return url, server, thread


def _stop_mcp(server: uvicorn.Server, thread: threading.Thread) -> None:
    """Stop one pipeline MCP app (the fixture's teardown, reusable)."""
    server.should_exit = True
    thread.join(timeout=10)


@pytest.fixture(scope="module")
def runtime_server():
    """One real OpenCode process for the module; every test gets a fresh
    worktree location and pipeline MCP app below."""
    token = secrets.token_urlsafe(24)
    server_password = secrets.token_urlsafe(24)
    opencode_port = _free_port()

    # ``ignore_cleanup_errors`` is a Windows safety net only: process teardown
    # normally releases OpenCode's database before this context exits.
    with tempfile.TemporaryDirectory(
        prefix="pab-runtime-mcp-", ignore_cleanup_errors=True
    ) as temp_dir:
        root = Path(temp_dir)
        config_dir = root / "config"
        config_dir.mkdir()
        (config_dir / "opencode.json").write_text("{}", encoding="utf-8")
        env = os.environ.copy()
        env.update(
            {
                "PAB_MCP_TOKEN": token,
                "OPENCODE_SERVER_PASSWORD": server_password,
                "OPENCODE_CONFIG_DIR": str(config_dir),
                "XDG_CONFIG_HOME": str(root / "xdg-config"),
                "XDG_DATA_HOME": str(root / "xdg-data"),
                "XDG_STATE_HOME": str(root / "xdg-state"),
            }
        )
        creationflags = (
            subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
        )
        proc = subprocess.Popen(
            [
                OPENCODE or "opencode",
                "serve",
                "--hostname",
                "127.0.0.1",
                "--port",
                str(opencode_port),
            ],
            cwd=str(root),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            creationflags=creationflags,
        )
        try:
            _wait_until(
                lambda: (
                    (status := _http_probe(f"http://127.0.0.1:{opencode_port}"))
                    is not None
                    and status < 500
                ),
                timeout=30,
                description="OpenCode HTTP listener",
            )
            yield {
                "url": f"http://127.0.0.1:{opencode_port}",
                "password": server_password,
                "token": token,
                "root": root,
                "process": proc,
            }
        finally:
            _stop(proc)


@pytest.fixture
def runtime_stack(runtime_server):
    """Fresh MCP buses and worktree location around each test. The costly
    OpenCode process stays module-scoped; mutable registry state stays isolated
    by deleting this test's location entries before its worktree is removed."""
    pipeline_url, mcp_server, mcp_thread = _start_mcp(runtime_server["token"])
    try:
        replacement_url, replacement_server, replacement_thread = _start_mcp(
            runtime_server["token"]
        )
    except Exception:
        _stop_mcp(mcp_server, mcp_thread)
        raise

    worktree = tempfile.mkdtemp(prefix="pab-worktree-")
    try:
        yield {
            **runtime_server,
            "pipeline_url": pipeline_url,
            "replacement_url": replacement_url,
            # The sessions' location (a directory != the server's cwd).
            "worktree": worktree,
            # Function-scoped bus handles: incident tests may stop the primary,
            # while the next test receives a fresh one.
            "mcp_server": mcp_server,
            "mcp_thread": mcp_thread,
        }
    finally:
        _stop_mcp(mcp_server, mcp_thread)
        _stop_mcp(replacement_server, replacement_thread)
        client = OpenCodeClient(runtime_server["url"], runtime_server["password"])
        try:
            for name in ("pipeline", "codegraph", "playwright"):
                try:
                    client.remove_mcp_server(name, location=worktree)
                except Exception:  # noqa: BLE001 - teardown is best effort
                    pass
        finally:
            client.close()
        shutil.rmtree(worktree, ignore_errors=True)


@pytest.fixture
def playwright_mcp():
    """An ephemeral REAL Playwright MCP process — the same headless /
    wildcard-host intent as production's ``playwright_mcp`` compose service,
    bound to a LOOPBACK test port (production binds 0.0.0.0; the probe only
    needs the OpenCode server's dial to succeed). Yields its ``/mcp`` URL.

    Two ENVIRONMENTAL skips, never a hard failure (the probe is additive —
    the Pipeline/CodeGraph live coverage stands on its own): no ``npx`` to
    fetch ``@playwright/mcp`` on the fly, or the server not coming up within
    the wait (a cold npx fetch, a missing browser)."""
    if NPX is None:
        pytest.skip(
            "npx not available — the Playwright MCP live probe fetches "
            "@playwright/mcp on the fly",
            pytrace=False,
        )
    port = _free_port()
    creationflags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    proc = subprocess.Popen(
        [
            NPX,
            "@playwright/mcp@latest",
            "--headless",
            "--browser=chromium",
            f"--port={port}",
            "--host=127.0.0.1",
            "--allowed-hosts=*",
            "--isolated",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        creationflags=creationflags,
    )
    url = f"http://127.0.0.1:{port}/mcp"
    try:
        deadline = time.monotonic() + 90.0
        port_open = False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                break  # the process exited (fetch/browser failure) — skip
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    port_open = True
                    break
            except OSError:
                time.sleep(0.2)
        if not port_open:
            pytest.skip(
                "the Playwright MCP process did not come up within the wait "
                "(cold npx fetch or missing browser) — skipping the Playwright "
                "live probe; the Pipeline/CodeGraph coverage stands on its own",
                pytrace=False,
            )
        yield url
    finally:
        _stop(proc)


@pytest.mark.skipif(NPX is None, reason="npx not available — the Playwright MCP live probe fetches @playwright/mcp on the fly")
def test_runtime_injection_connects_playwright(runtime_stack, playwright_mcp):
    """The Playwright entry rides the SAME production injector and reaches a
    REAL headless Playwright MCP service: the worktree-scoped entry becomes
    ``connected`` (the OpenCode server completed the MCP handshake against the
    live service), and the server's DEFAULT registry stays free of it (the
    location-scoping the sessions depend on).

    Playwright is best effort in production (a missing URL / an unreachable
    service only warns — the agents degrade to non-browser probes), but a
    correctly-configured stack injects it. The URL rides ``playwright_url``
    exactly as production passes the backend's ``PAB_PLAYWRIGHT_MCP_URL``.
    """
    client = OpenCodeClient(runtime_stack["url"], runtime_stack["password"])
    location = runtime_stack["worktree"]
    try:
        outcome = ensure_mcp_servers(
            client,
            url=runtime_stack["pipeline_url"],
            token=runtime_stack["token"],
            playwright_url=playwright_mcp,
            location=location,
        )
        assert "pipeline" in outcome
        assert "playwright" in outcome
        statuses = _wait_for_statuses(
            client,
            {"pipeline": "connected", "playwright": "connected"},
            location=location,
        )
        assert statuses["playwright"].get("status") == "connected", statuses
        # Location scoping: the DEFAULT (unscoped) registry never sees the
        # entries — they exist only where the sessions resolve them.
        default_names = _unscoped_names(
            runtime_stack["url"], runtime_stack["password"]
        )
        assert "playwright" not in default_names, (
            "the injected playwright entry leaked into the server's DEFAULT "
            f"location — sessions in {location!r} would not resolve it: "
            f"{default_names!r}"
        )
    finally:
        client.close()


def test_runtime_injection_connects_pipeline_and_codegraph(runtime_stack):
    """Production injection reaches a real server and yields usable toolchains.

    The injector carries the stack bearer resolved from the backend's
    environment (the runtime registry cannot interpolate host-side
    ``{env:…}`` placeholders on this OpenCode version — module docstring).
    A connected status proves the full chain: the authenticated runtime PUT,
    the entry's registration, and a completed authenticated MCP handshake
    against the real pipeline app with that bearer.
    """
    client = OpenCodeClient(runtime_stack["url"], runtime_stack["password"])
    location = runtime_stack["worktree"]
    try:
        outcome = ensure_mcp_servers(
            client,
            url=runtime_stack["pipeline_url"],
            token=runtime_stack["token"],
            location=location,
        )
        assert "pipeline" in outcome
        assert "codegraph" in outcome

        statuses = _wait_for_statuses(
            client,
            {"pipeline": "connected", "codegraph": "connected"},
            location=location,
        )
        assert statuses["pipeline"].get("status") == "connected", statuses
        # A failed/needs_auth entry can still be present; this assertion keeps
        # the reason visible rather than reducing the finding to a boolean.
        assert "error" not in statuses["pipeline"], statuses["pipeline"]
        assert statuses["codegraph"].get("status") == "connected", statuses

        # Replacement is not merely “keep the first entry”: re-running the
        # production injector with a different healthy reporting-bus URL must
        # converge on the replacement. The entry counts prove no duplicates.
        replacement_outcome = ensure_mcp_servers(
            client,
            url=runtime_stack["replacement_url"],
            token=runtime_stack["token"],
            location=location,
        )
        assert "pipeline" in replacement_outcome
        replaced = _wait_for_statuses(
            client,
            {"pipeline": "connected", "codegraph": "connected"},
            location=location,
        )
        assert replaced["pipeline"].get("status") == "connected"
        assert "error" not in replaced["pipeline"]
        names = [
            entry.get("name")
            for entry in client.list_mcp_servers(location=location)
        ]
        assert names.count("pipeline") == 1
        assert names.count("codegraph") == 1

        # The literal bearer is allowed only in the OpenCode server's runtime
        # registry / request path — never in its config, data, state, logs, or
        # any other file beneath the isolated ephemeral root.
        _assert_no_token_on_disk(runtime_stack["root"], runtime_stack["token"])
    finally:
        client.close()


def test_readiness_gate_sees_a_dead_bus_and_converges_after_revival(runtime_stack):
    """The thread-3 incident shape against the REAL pair: the pipeline MCP
    is DOWN while the node injects — the connection attempt fails, the
    readiness gate refuses the dead bus (loud, diagnosed — never a silent
    proceed), and reviving the bus on the SAME address converges the failed
    entry back through a plain re-injection.

    What each step proves:

    1. Bus down AT injection time (the deploy-blip / container-recreate
       shape — the post-mortem's exact situation): the first connection
       attempt hits a dead host, the registry degrades off ``connected``,
       and :func:`ensure_mcp_servers` raises :class:`McpBusUnavailable`
       carrying the OBSERVED status + the host URL — the diagnosis the
       operator gets instead of a stage burning its signal timeout.
    2. Revived bus on the SAME address (the container comes back — the
       entry's config never changes) + the SAME-config re-injection: the
       gate's ``/connect`` lever (fires at the first window end — passive
       reading can NEVER heal a failed entry, and a same-config replace-PUT
       provokes nothing, both verified live) converges the FAILED entry
       back to ``connected``. This is the post-mortem's open question
       answered empirically: does the forced re-dial revive a FAILED entry?
       The recycle loop's gated re-assert (and the operator's next-issue
       re-injection) ride on the answer — if this ever fails, the lever is
       dead and the restart path needs a stronger revival.

    NOTE (empirical, v2.6.7): killing an ESTABLISHED connection leaves the
    registry optimistically ``connected`` — a silent death is NOT visible
    in the status (no attempt happens until a tool call rides the dead
    connection). The gate + the monitor key on the attempt-failure shape
    (the post-mortem's); the silent-death residual is documented in
    docs/setup.md, not testable here without an LLM in the loop.
    """
    client = OpenCodeClient(runtime_stack["url"], runtime_stack["password"])
    url = runtime_stack["pipeline_url"]
    token = runtime_stack["token"]
    location = runtime_stack["worktree"]
    revived_server = None
    revived_thread = None
    try:
        # 1. Kill the bus BEFORE the injection lands: the connection attempt
        #    hits a dead host, the gate refuses with the diagnosis.
        _stop_mcp(runtime_stack["mcp_server"], runtime_stack["mcp_thread"])
        with pytest.raises(McpBusUnavailable) as excinfo:
            ensure_mcp_servers(
                client, url=url, token=token, ready_timeout=1.0,
                location=location,
            )
        message = str(excinfo.value)
        assert "not connected" in message
        assert "last observed status" in message
        assert url in message
        # The diagnosis STAMPS the location: the registry is location-scoped,
        # so WHERE the entry was checked is part of what the operator reads.
        assert location in message

        # 2. Revive the bus on the SAME address (the port the injected entry
        #    carries) and re-inject with the SAME config: the gate's /connect
        #    lever (first window end, t≈30 — the 60s budget gives the
        #    re-dial's convergence room to be observed) must converge the
        #    failed entry back to connected.
        port = int(url.rsplit(":", 1)[1].split("/")[0])
        revived_url, revived_server, revived_thread = _start_mcp(token, port)
        assert revived_url == url  # the entry's address never changed
        outcome = ensure_mcp_servers(
            client, url=url, token=token, ready_timeout=60.0,
            location=location,
        )
        assert "connected" in outcome
    finally:
        if revived_server is not None:
            _stop_mcp(revived_server, revived_thread)
        client.close()


def test_connect_route_revives_a_failed_entry(runtime_stack):
    """The lever's empirical basis, pinned against the REAL pair: the gate's
    revival route ``POST /api/experimental/mcp/{name}/connect`` forces a
    fresh dial of the entry AS REGISTERED.

    What each step proves (all verified empirically against v2.6.7 before
    the lever shipped — this test keeps them pinned):

    1. A dead bus at injection makes the entry ``failed`` (the dial dies;
       the registry tells the truth about ATTEMPT failures).
    2. Reviving the bus on the SAME address does NOT heal the entry
       passively (stickiness — the client never re-dials on its own).
    3. ``/connect`` converges the failed entry to ``connected`` without
       touching the registration (the config never changes — the lever's
       whole point: force the dial, keep the entry).
    """
    client = OpenCodeClient(runtime_stack["url"], runtime_stack["password"])
    url = runtime_stack["pipeline_url"]
    token = runtime_stack["token"]
    location = runtime_stack["worktree"]
    revived_server = None
    revived_thread = None
    try:
        # 1. Dead bus at injection -> the entry fails.
        _stop_mcp(runtime_stack["mcp_server"], runtime_stack["mcp_thread"])
        client.add_mcp_server("pipeline", pipeline_config(url, token), location=location)
        _wait_for_statuses(
            client, {"pipeline": "failed"}, location=location, timeout=15.0
        )

        # 2. Revive on the SAME address: passive recovery must NOT happen.
        port = int(url.rsplit(":", 1)[1].split("/")[0])
        _url, revived_server, revived_thread = _start_mcp(token, port)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            statuses = _status_by_name(client, location=location)
            assert statuses.get("pipeline", {}).get("status") == "failed", (
                f"the failed entry recovered PASSIVELY — stickiness is gone "
                f"and the lever's premise changed: {statuses!r}"
            )
            time.sleep(0.25)

        # 3. The lever: /connect forces the fresh dial -> connected. The lever
        #    is scoped like every op: it re-dials the entry in the location
        #    the SESSION resolves, never the server's default.
        client.connect_mcp_server("pipeline", location=location)
        _wait_for_statuses(
            client, {"pipeline": "connected"}, location=location, timeout=15.0
        )
    finally:
        if revived_server is not None:
            _stop_mcp(revived_server, revived_thread)
        client.close()


def test_injection_is_scoped_to_the_sessions_worktree_location(runtime_stack):
    """The location-scoping pin — the pipeline-blind-session bug's exact
    shape, reproduced and closed against the REAL server.

    The bug: the runtime MCP registry is per-LOCATION, agent sessions resolve
    MCP against the worktree location they run in, but the (pre-fix)
    injector wrote through UNSCOPED routes — so ``pipeline`` landed in the
    server's DEFAULT location (its process cwd) while every session resolved
    its worktree's. The registry read said ``connected`` (at the default)
    while no session ever saw the tools. The pre-fix live tests could not
    catch this structurally: they read status at the very location they
    injected.

    What this pin proves, with the worktree location DIFFERENT from the
    server's cwd (like production's per-issue worktrees):

    1. Production injection scoped to the worktree converges to
       ``connected`` THERE — what the sessions actually resolve.
    2. The server's DEFAULT (unscoped) registry NEVER sees the entries —
       the raw read the client refuses to make (location is mandatory) is
       exactly the read that would have exposed the old bug.
    """
    client = OpenCodeClient(runtime_stack["url"], runtime_stack["password"])
    location = runtime_stack["worktree"]
    try:
        ensure_mcp_servers(
            client,
            url=runtime_stack["pipeline_url"],
            token=runtime_stack["token"],
            location=location,
        )
        statuses = _wait_for_statuses(
            client,
            {"pipeline": "connected", "codegraph": "connected"},
            location=location,
        )
        assert statuses["pipeline"].get("status") == "connected", statuses
        assert statuses["codegraph"].get("status") == "connected", statuses

        # The differential: the DEFAULT location stayed clean — the injected
        # entries exist ONLY where the sessions resolve them.
        default_names = _unscoped_names(runtime_stack["url"], runtime_stack["password"])
        assert "pipeline" not in default_names, (
            "the injected pipeline entry leaked into the server's DEFAULT "
            f"location — sessions in {location!r} would not resolve it: "
            f"{default_names!r}"
        )
    finally:
        client.close()
