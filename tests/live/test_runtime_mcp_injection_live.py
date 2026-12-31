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

It lives under ``tests/live`` and is therefore skipped by the unit suite. Set
``PAB_LIVE=1`` and boot the documented stack when running the complete live
collection; this module itself needs only the locally installed OpenCode and
codegraph binaries and creates all of its own ephemeral state.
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

pytestmark = [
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


def _status_by_name(client: OpenCodeClient) -> dict[str, dict]:
    listing = client.list_mcp_servers()
    if not isinstance(listing, list):
        pytest.fail(f"GET /api/mcp returned an unexpected listing: {listing!r}")
    result: dict[str, dict] = {}
    for entry in listing:
        if isinstance(entry, dict) and entry.get("name"):
            result[str(entry["name"])] = entry.get("status") or {}
    return result


def _wait_for_statuses(
    client: OpenCodeClient,
    expected: dict[str, str],
    *,
    timeout: float = 30.0,
) -> dict[str, dict]:
    deadline = time.monotonic() + timeout
    statuses: dict[str, dict] = {}
    while time.monotonic() < deadline:
        statuses = _status_by_name(client)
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
        lambda: httpx.get(f"{url.rsplit('/', 1)[0]}/health", timeout=1).status_code
        == 200,
        timeout=20,
        description="pipeline MCP health route",
    )
    return url, server, thread


def _stop_mcp(server: uvicorn.Server, thread: threading.Thread) -> None:
    """Stop one pipeline MCP app (the fixture's teardown, reusable)."""
    server.should_exit = True
    thread.join(timeout=10)


@pytest.fixture
def runtime_stack():
    """Real pipeline MCP app + real OpenCode process, both ephemeral."""
    token = secrets.token_urlsafe(24)
    server_password = secrets.token_urlsafe(24)
    opencode_port = _free_port()
    pipeline_url, mcp_server, mcp_thread = _start_mcp(token)
    try:
        replacement_url, replacement_server, replacement_thread = _start_mcp(token)
    except Exception:
        mcp_server.should_exit = True
        mcp_thread.join(timeout=10)
        raise

    # ``ignore_cleanup_errors`` is a Windows safety net only: the process
    # teardown in ``finally`` normally releases OpenCode's database before this
    # block exits. Never allow cleanup to mask the test result.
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
                lambda: httpx.get(
                    f"http://127.0.0.1:{opencode_port}", timeout=1
                ).status_code < 500,
                timeout=30,
                description="OpenCode HTTP listener",
            )
            yield {
                "url": f"http://127.0.0.1:{opencode_port}",
                "password": server_password,
                "pipeline_url": pipeline_url,
                "replacement_url": replacement_url,
                "token": token,
                "root": root,
                "process": proc,
                # The PRIMARY pipeline MCP app's handles — the incident-shape
                # test stops and revives it (the fixture's teardown stops the
                # same handles: idempotent for an already-stopped server).
                "mcp_server": mcp_server,
                "mcp_thread": mcp_thread,
            }
        finally:
            _stop(proc)
            for server, thread in (
                (mcp_server, mcp_thread),
                (replacement_server, replacement_thread),
            ):
                server.should_exit = True
                thread.join(timeout=10)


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
    try:
        outcome = ensure_mcp_servers(
            client, url=runtime_stack["pipeline_url"], token=runtime_stack["token"]
        )
        assert "pipeline" in outcome
        assert "codegraph" in outcome

        statuses = _wait_for_statuses(
            client,
            {"pipeline": "connected", "codegraph": "connected"},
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
        )
        assert "pipeline" in replacement_outcome
        replaced = _wait_for_statuses(
            client,
            {"pipeline": "connected", "codegraph": "connected"},
        )
        assert replaced["pipeline"].get("status") == "connected"
        assert "error" not in replaced["pipeline"]
        names = [entry.get("name") for entry in client.list_mcp_servers()]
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
    revived_server = None
    revived_thread = None
    try:
        # 1. Kill the bus BEFORE the injection lands: the connection attempt
        #    hits a dead host, the gate refuses with the diagnosis.
        _stop_mcp(runtime_stack["mcp_server"], runtime_stack["mcp_thread"])
        with pytest.raises(McpBusUnavailable) as excinfo:
            ensure_mcp_servers(client, url=url, token=token, ready_timeout=1.0)
        message = str(excinfo.value)
        assert "not connected" in message
        assert "last observed status" in message
        assert url in message

        # 2. Revive the bus on the SAME address (the port the injected entry
        #    carries) and re-inject with the SAME config: the gate's /connect
        #    lever (first window end, t≈30 — the 60s budget gives the
        #    re-dial's convergence room to be observed) must converge the
        #    failed entry back to connected.
        port = int(url.rsplit(":", 1)[1].split("/")[0])
        revived_url, revived_server, revived_thread = _start_mcp(token, port)
        assert revived_url == url  # the entry's address never changed
        outcome = ensure_mcp_servers(client, url=url, token=token, ready_timeout=60.0)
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
    revived_server = None
    revived_thread = None
    try:
        # 1. Dead bus at injection -> the entry fails.
        _stop_mcp(runtime_stack["mcp_server"], runtime_stack["mcp_thread"])
        client.add_mcp_server("pipeline", pipeline_config(url, token))
        _wait_for_statuses(client, {"pipeline": "failed"}, timeout=15.0)

        # 2. Revive on the SAME address: passive recovery must NOT happen.
        port = int(url.rsplit(":", 1)[1].split("/")[0])
        _url, revived_server, revived_thread = _start_mcp(token, port)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            statuses = _status_by_name(client)
            assert statuses.get("pipeline", {}).get("status") == "failed", (
                f"the failed entry recovered PASSIVELY — stickiness is gone "
                f"and the lever's premise changed: {statuses!r}"
            )
            time.sleep(0.25)

        # 3. The lever: /connect forces the fresh dial -> connected.
        client.connect_mcp_server("pipeline")
        _wait_for_statuses(client, {"pipeline": "connected"}, timeout=15.0)
    finally:
        if revived_server is not None:
            _stop_mcp(revived_server, revived_thread)
        client.close()
